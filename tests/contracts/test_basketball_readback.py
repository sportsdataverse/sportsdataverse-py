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


@pytest.mark.parametrize("bad_id", [None, 0, -1])
def test_unidentified_dnps_do_not_create_roster_gaps_or_conflicting_identities(tmp_path, bad_id):
    args = _bundle(tmp_path, rosters=True)
    for name in ("player_box", "game_rosters"):
        path = args[2] / f"{name}.parquet"
        data = pl.read_parquet(path).with_columns(pl.col("game_id", "athlete_id").cast(pl.Int64))
        sides = data.filter(pl.col("game_id") == 401804860).unique("team_id")
        unidentified = sides.with_columns(pl.lit(bad_id, dtype=pl.Int64).alias("athlete_id"))
        if name == "player_box":
            unidentified = unidentified.with_columns(
                pl.lit(True).alias("did_not_play"), pl.lit(None, dtype=data.schema["points"]).alias("points")
            )
        pl.concat([data, unidentified, unidentified.head(1)]).write_parquet(path)
    findings = audit(*args)["findings"]
    assert findings["game_rosters.bad_key"]["rows"] == findings["player_box.bad_key"]["rows"] == 3
    assert set(findings) == {
        "game_rosters.bad_key",
        "player_box.bad_key",
        "game_rosters.release_digest",
        "player_box.release_digest",
    }


def test_roster_gaps_count_games_and_pairs_separately_from_rows(tmp_path):
    args = _bundle(tmp_path, rosters=True)
    games = args[2] / "game_rosters.parquet"
    season = args[2] / "rosters.parquet"
    rows = pl.read_parquet(games)
    first = rows.head(1)
    pl.concat([rows, first]).write_parquet(games)
    pl.read_parquet(season).join(first, on=["team_id", "athlete_id"], how="anti").write_parquet(season)
    findings = audit(*args)["findings"]
    assert findings["game_rosters.duplicate"]["rows"] == 2
    missing = findings["rosters.missing_player"]
    assert missing["rows"] == 2
    assert missing["games"] == missing["team_athlete_pairs"] == 1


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


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_partial_player_boxes_even_when_staging_matches(tmp_path, league):
    manifest, schedule, release = _bundle(tmp_path, league, rosters=league == "mbb")
    path = release / "player_box.parquet"
    players = pl.read_parquet(path)
    players.unique(["game_id", "team_id"]).write_parquet(path)
    plan = json.loads(manifest.read_bytes())
    plan["files"]["player_box"]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    manifest.write_text(json.dumps(plan))
    findings = audit(manifest, schedule, release)["findings"]
    assert "player_box.release_digest" not in findings
    assert findings["player_box.incomplete"]["rows"] == 4
    assert findings["player_box.points"]["rows"] == 4
    if league == "mbb":
        assert findings["player_box.missing_player"]["rows"] == players.height - 4


def test_opposing_player_identity_not_hidden_by_team_keys(tmp_path):
    args = _bundle(tmp_path, rosters=True)
    for name in ("player_box", "game_rosters"):
        path = args[2] / f"{name}.parquet"
        df = pl.read_parquet(path)
        first = df.row(0, named=True)
        opponent = df.filter((pl.col("game_id") == first["game_id"]) & (pl.col("team_id") != first["team_id"])).row(
            0, named=True
        )
        df.with_columns(
            pl.when((pl.col("game_id") == first["game_id"]) & (pl.col("athlete_id") == opponent["athlete_id"]))
            .then(pl.lit(first["athlete_id"]))
            .otherwise("athlete_id")
            .alias("athlete_id")
        ).write_parquet(path)
    findings = audit(*args)["findings"]
    for name in ("player_box", "game_rosters"):
        assert findings[name + ".both_sides"]["rows"] == 2
        assert name + ".duplicate" not in findings


def test_missing_zero_points_is_not_a_dnp(tmp_path):
    args = _bundle(tmp_path)
    path = args[2] / "player_box.parquet"
    players = pl.read_parquet(path)
    zero = players.filter((pl.col("points") == 0) & ~pl.col("did_not_play")).row(0, named=True)
    players.with_columns(
        pl.when((pl.col("game_id") == zero["game_id"]) & (pl.col("athlete_id") == zero["athlete_id"]))
        .then(None)
        .otherwise("points")
        .alias("points")
    ).write_parquet(path)
    findings = audit(*args)["findings"]
    assert findings["player_box.invalid_points"]["rows"] == 1
    assert findings["player_box.points"]["examples"][0]["points"] is None
    assert findings["player_box.points"]["unverified_sides"] == 1
    assert findings["player_box.points"]["mismatched_sides"] == 0


@pytest.mark.parametrize("defect", ["unknown", "duplicate"])
def test_five_players_require_five_unambiguous_identities(tmp_path, defect):
    args = _bundle(tmp_path)
    path = args[2] / "player_box.parquet"
    rows = pl.read_parquet(path).with_columns(pl.col("athlete_id").cast(pl.Int64))
    five = rows.filter((pl.col("team_id") == 2335) & ~pl.col("did_not_play")).head(5)
    assert five.height == 5
    if defect == "unknown":
        first = pl.col("athlete_id") == five["athlete_id"][0]
        five = five.with_columns(pl.when(first).then(0).otherwise("athlete_id").alias("athlete_id"))
    else:
        five = pl.concat([five, five.head(1)])
    others = rows.filter(pl.col("team_id") != 2335)
    # A real point difference on the other side must remain distinguishable.
    others = others.with_columns(
        pl.when((pl.col("team_id") == 338) & ~pl.col("did_not_play"))
        .then(pl.col("points") + 1)
        .otherwise("points")
        .alias("points")
    )
    pl.concat([five, others], how="vertical_relaxed").write_parquet(path)
    findings = audit(*args)["findings"]
    assert findings["player_box.incomplete"]["examples"][0]["players"] == 4
    assert findings["player_box.points"]["unverified_sides"] == 1
    assert findings["player_box.points"]["mismatched_sides"] == 1


@pytest.mark.parametrize("league", ["mbb", "wbb"])
def test_college_rescore_preserves_other_columns_and_types(tmp_path, league):
    plan, schedule, release = _bundle(tmp_path, league)
    path = release / "pbp.parquet"
    before = CAPTURE / f"{league}_pbp.parquet"
    assert audit(plan, schedule, release, wp_baseline=before)["status"] == "clean"
    with pytest.raises(ValueError, match="aliases"):
        audit(plan, schedule, release, wp_baseline=path)
    raw = pl.read_parquet(before)
    for change, error in [
        (pl.col("home_score").cast(pl.Int32 if raw.schema["home_score"] != pl.Int32 else pl.Int64), "unrelated"),
        (pl.col("home_score").shift(1), "unrelated"),
        (pl.lit(float("nan")).alias("home_win_prob"), "invalid probability"),
        (pl.col("home_win_prob").alias("pregame_home_prob"), "varies"),
    ]:
        raw.with_columns(change).write_parquet(path)
        with pytest.raises(ValueError, match=error):
            audit(plan, schedule, release, wp_baseline=before)


@pytest.mark.parametrize("available", [True, False, None])
def test_missing_game_still_blocks_regardless_of_advertised_coverage(tmp_path, available):
    plan, schedule, release = _bundle(tmp_path)
    pl.read_parquet(schedule).with_columns(play_by_play_available=pl.lit(available, dtype=pl.Boolean)).write_parquet(
        schedule
    )
    path = release / "pbp.parquet"
    pl.read_parquet(path).filter(pl.col("game_id") != 401804860).write_parquet(path)
    missing = audit(plan, schedule, release)["findings"]["pbp.missing_game"]
    assert missing["rows"] == 1
    assert missing["availability"] == {
        "advertised": int(available is True),
        "unavailable": int(available is False),
        "unknown": int(available is None),
    }


def test_reject_ambiguous_availability(tmp_path):
    args = _bundle(tmp_path)
    pl.read_parquet(args[1]).with_columns(play_by_play_available=pl.lit("false")).write_parquet(args[1])
    with pytest.raises(ValueError, match="play_by_play_available"):
        audit(*args)


def test_invalid_play_identity_and_intermediate_score(tmp_path):
    args = _bundle(tmp_path)
    path = args[2] / "pbp.parquet"
    first = pl.col("game_play_number") == 1
    pl.read_parquet(path).with_columns(
        id=pl.when(first).then(0).otherwise("id"),
        home_score=pl.when(first).then(-1).otherwise("home_score"),
    ).write_parquet(path)
    failures = audit(*args)["findings"]
    assert failures["pbp.invalid_play"]["rows"] == failures["pbp.negative_score"]["rows"] == 2
    assert "pbp.final_score" not in failures


def test_terminal_tie_or_missing_ordinal_does_not_choose_by_file_order(tmp_path):
    args = _bundle(tmp_path)
    path = args[2] / "pbp.parquet"
    plays = pl.read_parquet(path)
    order = pl.col("game_play_number")
    last = order == order.max().over("game_id")
    ends = plays.filter(last).with_columns(home_score=pl.lit(None, dtype=plays.schema["home_score"]))
    for damaged in (
        pl.concat([plays, ends]),
        pl.concat([ends, plays]),
        plays.with_columns(game_play_number=pl.when(~last).then(order)),
    ):
        damaged.write_parquet(path)
        failures = audit(*args)["findings"]
        assert failures["pbp.ambiguous_end"]["rows"] == 2
        assert "pbp.invalid_play" in failures
        assert "pbp.final_score" not in failures


def test_terminal_score_reasons(tmp_path):
    args = _bundle(tmp_path)
    path = args[2] / "pbp.parquet"
    plays = pl.read_parquet(path)
    for reason, home, away in (
        ("incomplete", None, "away_score"),
        ("reversed", "away_score", "home_score"),
        ("mismatch", "home_score", "home_score"),
    ):
        plays.with_columns(
            home_score=pl.lit(None, dtype=pl.Int64) if home is None else pl.col(home), away_score=pl.col(away)
        ).write_parquet(path)
        finding = audit(*args)["findings"]["pbp.final_score"]
        assert finding["reasons"] == {reason: 2}
        assert {row["reason"] for row in finding["examples"]} == {reason}
