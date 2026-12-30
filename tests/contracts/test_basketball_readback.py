"""Independent schedule and roster readback using shipped 2026 parity captures."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil

import polars as pl
import pytest

from tools.validation.basketball_readback import _check_play_clocks, audit, main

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
            # Isolate the missing key. Copying an active line onto a DNP would also invent shots.
            unidentified = unidentified.with_columns(
                pl.lit(True).alias("did_not_play"),
                *[
                    pl.lit(None, dtype=data.schema[key]).alias(key)
                    for key in (
                        "points",
                        "field_goals_made",
                        "field_goals_attempted",
                        "three_point_field_goals_made",
                        "three_point_field_goals_attempted",
                        "free_throws_made",
                        "free_throws_attempted",
                        "assists",
                        "steals",
                        "blocks",
                        "offensive_rebounds",
                        "defensive_rebounds",
                        "rebounds",
                        "turnovers",
                    )
                ],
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


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_mismatched_team_counts_even_when_points_and_hashes_agree(tmp_path: Path, league: str) -> None:
    manifest, schedule, release = _bundle(tmp_path, league)
    path = release / "team_box.parquet"
    counts = [
        "field_goals_made",
        "field_goals_attempted",
        "three_point_field_goals_made",
        "three_point_field_goals_attempted",
        "free_throws_made",
        "free_throws_attempted",
        "assists",
    ]
    teams = pl.read_parquet(path)
    teams.with_columns(pl.col(counts) + 1).write_parquet(path)
    plan = json.loads(manifest.read_bytes())
    plan["files"]["team_box"]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    manifest.write_text(json.dumps(plan))
    findings = audit(manifest, schedule, release)["findings"]
    assert "team_box.release_digest" not in findings
    assert "player_box.points" not in findings
    assert findings["team_box.scoring_identity"]["rows"] == 4
    for stat in counts:
        gap = findings[f"player_box.{stat}"]
        assert gap["mismatched_sides"] == 4 and gap["unverified_sides"] == 0
        assert all(e["observed"] + 1 == e["expected"] for e in gap["examples"])


def test_individual_scoring_errors_can_cancel_at_team_level(tmp_path: Path) -> None:
    args = _bundle(tmp_path)
    path = args[2] / "player_box.parquet"
    players = pl.read_parquet(path)
    pair = players.filter((pl.col("team_id") == 338) & (pl.col("points") > 0)).head(2)
    first, second = pair["athlete_id"].to_list()
    player = pl.col("athlete_id")
    players.with_columns(
        points=pl.col("points") + (player == first).cast(pl.Int32) - (player == second).cast(pl.Int32)
    ).write_parquet(path)
    findings = audit(*args)["findings"]
    assert "player_box.points" not in findings
    assert findings["player_box.scoring_identity"]["rows"] == 2


@pytest.mark.parametrize("defect", ["unknown", "negative", "dnp"])
def test_a_bad_assist_line_blocks_only_that_total(tmp_path: Path, defect: str) -> None:
    args = _bundle(tmp_path)
    path = args[2] / "player_box.parquet"
    players = pl.read_parquet(path)
    target = players.filter(pl.col("did_not_play") if defect == "dnp" else pl.col("assists") == 0)
    changed = {"unknown": None, "negative": -1, "dnp": 1}[defect]
    players.with_columns(
        assists=pl.when(pl.col("athlete_id") == target["athlete_id"][0]).then(pl.lit(changed)).otherwise("assists")
    ).write_parquet(path)
    findings = audit(*args)["findings"]
    assert findings["player_box.invalid_assists"]["rows"] == 1
    gap = findings["player_box.assists"]
    assert gap["unverified_sides"] == 1 and gap["mismatched_sides"] == 0
    assert gap["examples"][0]["observed"] is None
    assert "player_box.field_goals_made" not in findings


def test_shot_bounds_and_missing_team_values(tmp_path: Path) -> None:
    args = _bundle(tmp_path)
    path = args[2] / "team_box.parquet"
    teams = pl.read_parquet(path)
    teams.with_columns(
        three_point_field_goals_attempted=pl.col("field_goals_attempted"),
        free_throws_attempted=pl.col("free_throws_made") - 1,
        assists=pl.lit(None),
    ).write_parquet(path)
    failures = audit(*args)["findings"]
    assert failures["team_box.two_point_makes_above_attempts"]["rows"] == 4
    assert failures["team_box.free_throws_made_above_free_throws_attempted"]["rows"] == 4
    assert failures["team_box.invalid_assists"]["rows"] == 4
    assert failures["player_box.assists"]["unverified_sides"] == 4
    assert "team_box.scoring_identity" not in failures


def test_absent_optional_columns_are_distinct_from_corrupt_values(tmp_path: Path) -> None:
    args = _bundle(tmp_path)
    path = args[2] / "team_box.parquet"
    teams = pl.read_parquet(path)
    teams.drop("field_goals_made", "assists").write_parquet(path)
    result = audit(*args)
    assert set(result["findings"]) == {"team_box.release_digest"}
    assert set(result["skipped_comparisons"]) == {"field_goals_made", "assists"}
    assert "assists" not in result["checks"]["team_box"]["available_counts"]
    assert "assists" in result["checks"]["player_box"]["available_counts"]
    teams.with_columns(assists=pl.col("assists") + 0.5).write_parquet(path)
    with pytest.raises(ValueError, match="invalid assists dtype"):
        audit(*args)


def test_repeated_rows_do_not_multiply_or_invent_mismatches(tmp_path: Path) -> None:
    args = _bundle(tmp_path)
    for box in ("team_box", "player_box"):
        path = args[2] / f"{box}.parquet"
        rows = pl.read_parquet(path)
        row = rows.head(1) if box == "team_box" else rows.filter(pl.col("assists") > 0).head(1)
        pl.concat([rows, row]).write_parquet(path)
        gap = audit(*args)["findings"]["player_box.assists"]
        assert gap["mismatched_sides"] == 0
        assert gap["unverified_sides"] == 1
        rows.write_parquet(path)


def test_matching_assists_cannot_exceed_team_makes(tmp_path: Path) -> None:
    plan, schedule, release = _bundle(tmp_path)
    metadata = json.loads(plan.read_bytes())
    path = release / "player_box.parquet"
    players = pl.read_parquet(path).with_columns(assists=pl.when(pl.col("did_not_play")).then(0).otherwise(100))
    players.write_parquet(path)
    totals = players.group_by("game_id", "team_id").agg(pl.col("assists").sum())
    team_path = release / "team_box.parquet"
    pl.read_parquet(team_path).drop("assists").join(totals, on=["game_id", "team_id"]).write_parquet(team_path)
    for file in (path, team_path):
        metadata["files"][file.stem]["sha256"] = hashlib.sha256(file.read_bytes()).hexdigest()
    plan.write_text(json.dumps(metadata))
    result = audit(plan, schedule, release)
    assert set(result["findings"]) == {"team_box.assists_above_makes"}
    assert result["findings"]["team_box.assists_above_makes"]["rows"] == 4


@pytest.mark.parametrize("scored", [False, True])
def test_roster_gap_invalidates_only_the_affected_side(tmp_path: Path, scored: bool) -> None:
    args = _bundle(tmp_path, rosters=True)
    path = args[2] / "player_box.parquet"
    players = pl.read_parquet(path)
    keys = ["game_id", "team_id", "athlete_id"]
    missing = players.filter(~pl.col("did_not_play") & ((pl.col("points") > 0) == scored)).select(keys).head(1)
    players.join(missing, on=keys, how="anti").write_parquet(path)
    findings = audit(*args)["findings"]
    assert findings["player_box.missing_player"]["rows"] == 1
    assert "player_box.incomplete" not in findings
    for key in ("points", "field_goals_made", "assists"):
        gap = findings["player_box." + key]
        assert gap["unverified_sides"] == 1
        assert gap["mismatched_sides"] == 0


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_partial_shot_lines_still_bound_the_final(tmp_path, league):
    args = _bundle(tmp_path, league)
    path = args[2] / "team_box.parquet"
    teams = pl.read_parquet(path).drop("three_point_field_goals_made")
    teams.with_columns(team_score=pl.lit(0)).write_parquet(path)
    low = audit(*args)["findings"]["team_box.outside_scoring_bounds"]
    assert low["rows"] == 4 and all(r["observed"] < r["expected"] for r in low["examples"])
    teams.with_columns(team_score=pl.lit(999)).write_parquet(path)
    high = audit(*args)["findings"]["team_box.outside_scoring_bounds"]
    assert high["rows"] == 4 and all(r["observed"] > r["expected"] for r in high["examples"])


def test_missing_makes_do_not_allow_half_a_basket(tmp_path):
    args = _bundle(tmp_path)
    path = args[2] / "player_box.parquet"
    players = pl.read_parquet(path)
    changed = (pl.col("points") > 0) & ~pl.col("did_not_play")
    players.with_columns(
        field_goals_made=pl.when(~changed).then("field_goals_made"),
        points=pl.when(changed).then(pl.col("points") + 1).otherwise("points"),
    ).write_parquet(path)
    gap = audit(*args)["findings"]["player_box.odd_field_goal_points"]
    assert gap["rows"] == players.filter(changed).height > 0
    assert all(r["observed"] % 2 == 1 for r in gap["examples"])


def test_assists_cannot_include_the_players_own_makes(tmp_path):
    args = _bundle(tmp_path)
    player_path, team_path = (args[2] / f"{name}_box.parquet" for name in ("player", "team"))
    players, teams = pl.read_parquet(player_path), pl.read_parquet(team_path)
    scorer = players.filter(pl.col("field_goals_made") > 0).row(0, named=True)
    side = (pl.col("game_id") == scorer["game_id"]) & (pl.col("team_id") == scorer["team_id"])
    made = teams.filter(side)["field_goals_made"].item()
    players.with_columns(
        assists=pl.when(~side)
        .then("assists")
        .when(pl.col("athlete_id") == scorer["athlete_id"])
        .then(made)
        .otherwise(0)
    ).write_parquet(player_path)
    teams.with_columns(assists=pl.when(side).then(made).otherwise("assists")).write_parquet(team_path)
    findings = audit(*args)["findings"]
    assert "player_box.assists" not in findings and "team_box.assists_above_makes" not in findings
    gap = findings["player_box.assists_above_teammate_makes"]
    assert gap["rows"] == 1
    assert gap["examples"][0]["expected"] == made - scorer["field_goals_made"]


def test_known_points_can_already_exceed_the_final_with_a_missing_line(tmp_path):
    args = _bundle(tmp_path)
    path = args[2] / "player_box.parquet"
    players = pl.read_parquet(path)
    side = (pl.col("team_id") == 338) & ~pl.col("did_not_play")
    first, second = players.filter(side)["athlete_id"].head(2).to_list()
    players.with_columns(
        points=pl.when(side & (pl.col("athlete_id") == first))
        .then(None)
        .when(side & (pl.col("athlete_id") == second))
        .then(999)
        .otherwise("points")
    ).write_parquet(path)
    findings = audit(*args)["findings"]
    assert findings["player_box.points"]["unverified_sides"] == 1
    excess = findings["player_box.known_points_above_final"]
    assert excess["rows"] == 1 and excess["examples"][0]["observed"] >= 999


def test_unrostered_participant_invalidates_only_their_side(tmp_path):
    args = _bundle(tmp_path, rosters=True)
    players = pl.read_parquet(args[2] / "player_box.parquet")
    path = args[2] / "game_rosters.parquet"
    keys = ["game_id", "team_id", "athlete_id"]
    absent = (
        players.filter(~pl.col("did_not_play") & (pl.col("points") == 0)).select(pl.col(keys).cast(pl.Int64)).head(1)
    )
    roster = pl.read_parquet(path).with_columns(pl.col(keys).cast(pl.Int64))
    roster.join(absent, on=keys, how="anti").write_parquet(path)
    findings = audit(*args)["findings"]
    assert findings["game_rosters.missing_player"]["rows"] == 1
    for key in ("points", "field_goals_made", "assists"):
        assert findings["player_box." + key]["unverified_sides"] == 1


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_optional_box_metadata_is_checked_against_finals(tmp_path, league):
    args = _bundle(tmp_path, league)
    for name, place in (("team_box", "team_home_away"), ("player_box", "home_away")):
        path = args[2] / f"{name}.parquet"
        frame = pl.read_parquet(path)
        frame.with_columns(
            pl.lit(None).alias(place),
            team_winner=~pl.col("team_winner"),
            opponent_team_id=pl.col("team_id"),
            opponent_team_score=pl.col("team_score"),
            team_uid=pl.lit(""),
        ).write_parquet(path)
    findings = audit(*args)["findings"]
    for name, place in (("team_box", "team_home_away"), ("player_box", "home_away")):
        rows = pl.read_parquet(args[2] / f"{name}.parquet").height
        for field in ("identity", place, "opponent_team_id", "opponent_team_score", "team_winner"):
            assert findings[f"{name}.{field}"]["rows"] == rows
    json.dumps(findings, allow_nan=False)


@pytest.mark.parametrize(
    "field,labels",
    [
        ("assists", ("assists",)),
        ("field_goals_attempted", ("field_goal_misses", "two_point_misses")),
        ("three_point_field_goals_attempted", ("three_point_misses",)),
        ("free_throws_attempted", ("free_throw_misses",)),
        ("field_goals_made", ("two_point_makes",)),
    ],
)
def test_partial_player_totals_reveal_impossible_known_subtotals(tmp_path, field, labels):
    args = _bundle(tmp_path)
    path = args[2] / "player_box.parquet"
    frame = pl.read_parquet(path)
    one, two = frame["athlete_id"].head(2).to_list()
    damaged = frame.with_columns(
        pl.when(pl.col("athlete_id") == one)
        .then(None)
        .when(pl.col("athlete_id") == two)
        .then(pl.col(field) + 100)
        .otherwise(field)
        .alias(field)
    )
    if field == "field_goals_made":
        damaged = damaged.with_columns(field_goals_attempted=pl.col("field_goals_attempted") + 100)
    damaged.write_parquet(path)
    findings = audit(*args)["findings"]
    assert findings["player_box." + field]["unverified_sides"] == 1
    for label in labels:
        row = findings[f"player_box.known_{label}_above_team"]["examples"][0]
        assert row["observed"] > row["expected"]


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_defensive_counts_and_unassigned_team_credits(tmp_path, league):
    args = _bundle(tmp_path, league)
    path = args[2] / "player_box.parquet"
    frame = pl.read_parquet(path)
    first = frame.filter(~pl.col("did_not_play")).row(0, named=True)
    mask = (pl.col("game_id") == first["game_id"]) & (pl.col("athlete_id") == first["athlete_id"])
    frame.with_columns(
        (pl.col(k) + pl.when(mask).then(100).otherwise(0)).alias(k)
        for k in ("steals", "blocks", "turnovers", "offensive_rebounds", "defensive_rebounds")
    ).write_parquet(path)
    findings = audit(*args)["findings"]
    for k in ("steals", "blocks"):
        assert findings["player_box." + k]["mismatched_sides"] == 1
    for k in ("turnovers", "offensive_rebounds", "defensive_rebounds"):
        assert findings[f"player_box.known_{k}_above_team"]["rows"] == 1
    assert findings["player_box.rebound_identity"]["rows"] == 1
    assert "team_box.rebound_identity" not in findings


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_score_changes_keep_corrections_distinct_from_final_agreement(tmp_path, league):
    plan, schedule, root = _bundle(tmp_path, league)
    result = audit(plan, schedule, root)
    changes = result["score_transitions"]
    plays = pl.read_parquet(root / "pbp.parquet")
    assert changes["compared"] == plays.height - 2 and changes["uncompared"] == 0
    assert not result["findings"]
    if league == "mbb":
        assert changes["rows"] == 0
    else:
        assert changes["reasons"]["decrease"] > 0
    if league == "wbb":
        assert all(changes["reasons"].values())
    assert len(changes["sample"]) <= 10
    plays.reverse().write_parquet(root / "pbp.parquet")
    assert audit(plan, schedule, root)["score_transitions"] == changes


@pytest.mark.parametrize(("damage", "skipped"), [("gap", 1), ("duplicate", 3), ("missing", 2)])
def test_ambiguous_transitions_do_not_generate_score_changes(tmp_path, damage, skipped):
    plan, schedule, root = _bundle(tmp_path)
    path = root / "pbp.parquet"
    plays = pl.read_parquet(path)
    pick = (pl.col("game_id") == 401804860) & (pl.col("game_play_number") == 5)
    if damage == "gap":
        plays = plays.filter(~pick)
    elif damage == "duplicate":
        plays = pl.concat([plays, plays.filter(pick)])
    else:
        plays = plays.with_columns(pl.when(~pick).then("home_score").alias("home_score"))
    plays.write_parquet(path)
    report = audit(plan, schedule, root)
    assert report["score_transitions"]["uncompared"] == skipped
    assert report["score_transitions"]["rows"] == 0
    if damage == "missing":
        assert "pbp.missing_score" in report["findings"]


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_scoring_markers_are_independent_of_terminal_agreement(tmp_path, league):
    result = audit(*_bundle(tmp_path, league))
    assert not result["findings"]
    credit = result["score_credits"]
    assert not credit["unverified_sides"]
    if league == "wbb":
        assert credit["status"] == "review"
        assert {(row["game_id"], row["observed"], row["expected"]) for row in credit["sample"]} == {
            (401806600, 95, 72),
            (401806600, 74, 60),
        }
    else:
        assert credit["status"] == "matched"


@pytest.mark.parametrize(
    ("column", "value", "reason"),
    [
        ("scoring_play", None, "unknown"),
        ("team_id", None, "unassigned"),
        ("score_value", 0, "invalid"),
        ("id", None, "repeated"),
    ],
)
def test_incomplete_play_credits_withhold_only_the_affected_game(tmp_path, column, value, reason):
    plan, schedule, root = _bundle(tmp_path)
    path = root / "pbp.parquet"
    plays = pl.read_parquet(path)
    key = plays.filter(pl.col("scoring_play"))["id"][0]
    plays.with_columns(
        pl.when(pl.col("id") == key).then(pl.lit(value, dtype=plays.schema[column])).otherwise(column).alias(column)
    ).write_parquet(path)
    credit = audit(plan, schedule, root)["score_credits"]
    assert credit["status"] == "review" and credit["unverified_sides"] == 2
    assert credit["blocked_rows"][reason] == 1 and not credit["sample"]


@pytest.mark.parametrize(
    ("key", "value", "reason"),
    [
        ("period_number", 0, "bounds"),
        ("clock_display_value", "0:60", "format"),
        ("time", "00:00", "time"),
        ("clock_minutes", 1, "minutes"),
        ("clock_seconds", 0.0, "seconds"),
        ("start_quarter_seconds_remaining", None, "start_quarter_seconds_remaining"),
    ],
)
def test_readback_clock_preserves_subsecond_credits(tmp_path, key, value, reason):
    plan, schedule, root = _bundle(tmp_path, "nba")
    path = root / "pbp.parquet"
    plays = pl.read_parquet(path)
    selected = pl.col("clock_display_value") == "0:0.9"
    plays.with_columns(
        pl.when(selected).then(pl.lit(value, dtype=plays.schema[key])).otherwise(key).alias(key)
    ).write_parquet(path)
    result = audit(plan, schedule, root)
    assert result["findings"]["pbp.clock_" + reason]["rows"] == plays.filter(selected).height
    assert not result["skipped_clock_checks"]


def test_clock_respects_overtime_and_unavailable_context(tmp_path):
    plan, schedule, root = _bundle(tmp_path, "nba")
    path = root / "pbp.parquet"
    plays = pl.read_parquet(path)
    selected = (pl.col("period_number") == 5) & (pl.col("clock_minutes") == 5)
    plays.drop("time").with_columns(
        pl.when(selected).then(pl.lit("5:00.1")).otherwise("clock_display_value").alias("clock_display_value")
    ).write_parquet(path)
    result = audit(plan, schedule, root)
    assert result["findings"]["pbp.clock_bounds"]["rows"] == plays.filter(selected).height
    assert result["skipped_clock_checks"] == ["time"]


@pytest.mark.parametrize(("league", "year", "first_quarters"), [("wbb", 2012, 2016), ("wnba", 2005, 2006)])
def test_womens_clock_bounds_are_season_aware(league, year, first_quarters):
    root = Path(__file__).parents[1] / "fixtures"
    if league == "wbb":
        plays = pl.read_parquet(root / "bb_pbp_descriptor_flags" / "espn_wbb_pbp_2012.parquet")
    else:
        # The captured 2005 double overtime uses seconds from period start's clock.
        plays = pl.read_parquet(root / "bb_lineup_seasons" / "wnba_pbp_2005.parquet").select(
            "game_id",
            period_number="period",
            clock_display_value=pl.col("seconds_remaining").map_elements(
                lambda seconds: f"{int(seconds) // 60}:{seconds % 60:04.1f}", return_dtype=pl.String
            ),
        )
    findings = {}
    _check_play_clocks(findings, plays, league, year)
    assert not findings
    _check_play_clocks(findings, plays, league, first_quarters)
    assert findings["pbp.clock_bounds"]["rows"] > 0


def test_individual_markers_with_scoreboard_evidence(tmp_path):
    plan, schedule, root = _bundle(tmp_path, "wbb")
    audit_steps = audit(plan, schedule, root)["score_transitions"]["markers"]
    assert audit_steps["rows"] == 62
    assert audit_steps["reasons"] == dict(no_change=1, unmarked_score=34, wrong_side=2, wrong_value=4, correction=22)
    first = audit_steps["sample"][0]
    assert first["game_id"] == 401806600 and first["game_play_number"] == 38 and first["unmarked_score"]
    path = root / "pbp.parquet"
    plays = pl.read_parquet(path)
    plays.filter((pl.col("game_play_number") != 37) | (pl.col("game_id") != 401806600)).write_parquet(path)
    fewer = audit(plan, schedule, root)["score_transitions"]["markers"]
    assert fewer["reasons"]["unmarked_score"] == 33
    plays.drop("scoring_play").write_parquet(path)
    assert audit(plan, schedule, root)["score_transitions"]["markers"] == {
        "status": "unavailable",
        "missing": ["scoring_play"],
    }


@pytest.mark.parametrize("league,unknown", [("nba", 0), ("wnba", 0), ("wbb", 0), ("mbb", 26)])
def test_marked_shooter_identity(tmp_path, league, unknown):
    plan, schedule, root = _bundle(tmp_path, league)
    result = audit(plan, schedule, root)["credit_identity"]
    assert result["reasons"]["unidentified"] == unknown
    assert result["rows"] == unknown and len(result["sample"]) <= 10
    if league == "nba":
        from tools.validation.basketball_readback import _credit_identity

        plays = pl.read_parquet(root / "pbp.parquet").filter("scoring_play").head(1)
        players = pl.read_parquet(root / "player_box.parquet")
        shooter = plays["shooter_player_id"][0]
        match = (pl.col("game_id") == plays["game_id"][0]) & (pl.col("athlete_id") == shooter)
        changed = plays.with_columns(assist_player_id=pl.lit(shooter), athlete_id_1=pl.lit(shooter + 1))
        reasons = _credit_identity(changed, players)["reasons"]
        assert reasons["primary_disagrees"] == reasons["self_assist"] == 1
        for box, reason in [
            (pl.concat([players, players.filter(match)]), "no_unique_box"),
            (players.with_columns(did_not_play=pl.lit(True)), "inactive_or_unknown"),
            (players.with_columns(team_id=pl.col("team_id") + 1), "opposite_box"),
        ]:
            assert _credit_identity(plays, box)["reasons"][reason] == 1
        assert _credit_identity(plays.drop("shooter_player_id"), players)["status"] == "unavailable"


@pytest.mark.parametrize("league", ["nba", "wnba", "mbb", "wbb"])
def test_scorer_totals_preserve_partial_gaps(tmp_path, league):
    plan, schedule, root = _bundle(tmp_path, league)
    result = audit(plan, schedule, root)["player_credit_totals"]
    if league == "wbb":
        assert result["over"] + result["under"] == 13 and result["partial"] == 0
        assert all(i["first_play"] <= i["last_play"] for i in result["sample"])
    elif league == "mbb":
        assert result["missing"] == 6 and result["partial"] == 9
        assert all(i["delta"] is None for i in result["sample"] if i["observed"] is None)
    else:
        assert not result["sample"]
        path = root / "pbp.parquet"
        plays = pl.read_parquet(path)
        event = plays.filter("scoring_play").head(1)
        pl.concat([plays, event]).write_parquet(path)
        repeated = audit(plan, schedule, root)["player_credit_totals"]
        assert repeated["partial"] == 1 and not repeated["over"]
        assert repeated["under"] + repeated["missing"] == 1
        box = root / "player_box.parquet"
        data = pl.read_parquet(box)
        plays.write_parquet(path)
        scorer = data.filter(
            (pl.col("game_id") == event["game_id"][0]) & (pl.col("athlete_id") == event["shooter_player_id"][0])
        )
        pl.concat([data, scorer]).write_parquet(box)
        assert audit(plan, schedule, root)["player_credit_totals"]["unmatched"] == 1


@pytest.mark.parametrize("league,count,gaps", [("nba", 104, 0), ("wnba", 90, 1), ("mbb", 54, 8), ("wbb", 67, 6)])
def test_assist_evidence_matches_captures(tmp_path, league, count, gaps):
    plan, schedule, root = _bundle(tmp_path, league)
    result = audit(plan, schedule, root)["assist_credits"]
    assert result["credited"] == count
    assert len(result["gaps"]["sample"]) == gaps
    if league == "mbb":
        assert result["reasons"]["invalid_pair"] == 1
        (event,) = result["review"]
        assert event["game_id"] == 401823340 and event["game_play_number"] == 408 and event["shooter_player_id"] is None
    else:
        assert not any(result["reasons"].values())
    if league == "wnba":
        (sample,) = result["gaps"]["sample"]
        assert (sample["game_id"], sample["athlete_id"], sample["assists"], sample["observed"]) == (
            401856954,
            4433791,
            10,
            9,
        )


@pytest.mark.parametrize(
    "field,reason",
    [
        ("is_assisted", "marker"),
        ("score_value", "not_field_goal"),
        ("athlete_id_2", "passer_conflict"),
        ("shooter_player_id", "invalid_pair"),
    ],
)
def test_untrusted_assist_is_excluded(tmp_path, field, reason):
    from tools.validation.basketball_readback import _assist_credits

    _, _, root = _bundle(tmp_path, "nba")
    data = pl.read_parquet(root / "pbp.parquet")
    players = pl.read_parquet(root / "player_box.parquet")
    event = data.filter("is_assisted").head(1)
    value = {
        "is_assisted": False,
        "score_value": 1,
        "athlete_id_2": -1,
        "shooter_player_id": event["assist_player_id"][0],
    }[field]
    damaged = data.with_columns(
        pl.when(pl.col("id") == event["id"][0])
        .then(pl.lit(value, dtype=data.schema[field]))
        .otherwise(field)
        .alias(field)
    )
    result = _assist_credits(damaged, players)
    assert result["reasons"][reason] == 1 and result["credited"] == 103
    assert result["gaps"]["partial"] == 1
    assert _assist_credits(data, players.drop("assists"))["status"] == "unavailable"


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_attempt_fields_allow_college_missed_values(tmp_path, league):
    plan, schedule, root = _bundle(tmp_path, league)
    assert not audit(plan, schedule, root)["shot_flags"]["rows"]


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("is_field_goal", None, "unknown"),
        ("is_free_throw", True, "shot_family"),
        ("is_missed_shot", True, "outcome"),
        ("points_attempted", 1, "attempt"),
        ("scoring_play", False, "marker"),
        ("score_value", 0, "credit"),
    ],
)
def test_shot_disagreements_preserve_event_keys(field, value, reason):
    from tools.validation.basketball_readback import _shot_flags

    play = pl.read_parquet(CAPTURE / "wbb_pbp.parquet").filter("is_made_shot").head(1)
    bad = play.with_columns(pl.lit(value, dtype=play.schema[field]).alias(field))
    result = _shot_flags(bad)
    assert result["rows"] == result["reasons"][reason] == 1
    assert result["sample"][0]["id"] == play["id"][0]
    assert _shot_flags(bad.drop("points_attempted"))["status"] == "unavailable"


@pytest.mark.parametrize(
    "league,observed,unknown,incomplete", [("wbb", 41, 0, 3), ("mbb", 48, 28, 0), ("nba", 70, 5, 1), ("wnba", 36, 1, 0)]
)
def test_throw_trip_coverage(tmp_path, league, observed, unknown, incomplete):
    plan, schedule, root = _bundle(tmp_path, league)
    trips = audit(plan, schedule, root)["free_throw_trips"]
    assert trips["trips"] == observed and trips["unassigned"] == 0
    assert trips["reasons"]["unnumbered"] == unknown and trips["reasons"]["incomplete"] == incomplete
    if league == "wbb":
        assert trips["reasons"]["sequence"] == 1
    path = root / "pbp.parquet"
    plays = pl.read_parquet(path)
    plays.reverse().write_parquet(path)
    assert audit(plan, schedule, root)["free_throw_trips"] == trips


@pytest.mark.parametrize(
    "field,value,reason",
    [
        ("ft_number", 0, "invalid"),
        ("ft_number", 1, "sequence"),
        ("ft_attempts", 3, "changed_size"),
        ("team_id", 1, "mixed"),
        ("period_number", 2, "mixed"),
        ("shooter_player_id", None, "missing_context"),
    ],
)
def test_throw_trip_integrity(field, value, reason):
    from tools.validation.basketball_readback import _throw_trips

    plays = pl.read_parquet(CAPTURE / "wbb_pbp.parquet").filter("is_free_throw").head(2)
    damaged = plays.with_columns(
        pl.when(pl.col("ft_number") == 2).then(pl.lit(value, dtype=plays.schema[field])).otherwise(field).alias(field)
    )
    assert _throw_trips(damaged)["reasons"][reason] == 1
    assert _throw_trips(plays.drop("ft_trip_id"))["status"] == "unavailable"
    assert _throw_trips(pl.concat([plays, plays.head(1)]))["unassigned"] == 2


@pytest.mark.parametrize(
    "league,differences",
    [
        ("nba", (0, 3, 0, 2, 0, 0)),
        ("wnba", (0, 1, 0, 1, 0, 0)),
        ("wbb", (2, 2, 1, 2, 2, 2)),
        ("mbb", (0, 0, 0, 0, 0, 0)),
    ],
)
def test_team_shooting_from_plays(tmp_path, league, differences):
    result = audit(*_bundle(tmp_path, league))["shot_flags"]["teams"]
    assert result["matched"] == 4 and not result["excluded"]
    assert all(v == 4 for v in result["measured"].values())
    assert tuple(result["differences"].values()) == differences


def test_partial_team_shot_evidence(tmp_path):
    from tools.validation.basketball_readback import _shot_flags

    _, _, root = _bundle(tmp_path, "mbb")
    plays = pl.read_parquet(root / "pbp.parquet")
    teams = pl.read_parquet(root / "team_box.parquet")
    damaged = teams.with_columns(field_goals_made=pl.lit(None, dtype=pl.Int64)).drop("free_throws_made")
    report = _shot_flags(plays, damaged)["teams"]
    assert report["missing"] == ["free_throws_made"] and report["measured"]["field_goals_made"] == 0
    repeated = pl.concat([teams, teams.head(1)])
    assert _shot_flags(plays, repeated)["teams"]["ambiguous_or_missing_box"] == 1
    duplicated = pl.concat([plays, plays.filter("is_field_goal").head(1)])
    assert _shot_flags(duplicated, teams)["teams"]["excluded"] == 2
    assert _shot_flags(plays.head(1), teams)["teams"]["without_attempts"] >= 3


@pytest.mark.parametrize(
    "league,matched,gaps,unexplained", [("nba", 37, 4, 0), ("wnba", 41, 1, 0), ("wbb", 39, 14, 0), ("mbb", 32, 3, 7)]
)
def test_player_shot_mix_from_plays(tmp_path, league, matched, gaps, unexplained):
    result = audit(*_bundle(tmp_path, league))["shot_flags"]
    panel = result["players"]
    assert (panel["matched"], panel["rows"], panel["unexplained_lines"]) == (matched, gaps, unexplained)
    assert panel["partial_disagreements"] == (3 if league == "mbb" else 0)
    if league == "mbb":
        assert panel["excluded"] == 66 and not result["teams"]["excluded"]
        assert all("athlete_id" in row for row in panel["unexplained_sample"])


def test_shooter_and_team_scopes_stay_independent(tmp_path):
    from tools.validation.basketball_readback import _shot_flags

    _, _, root = _bundle(tmp_path, "wnba")
    plays = pl.read_parquet(root / "pbp.parquet")
    teams = pl.read_parquet(root / "team_box.parquet")
    players = pl.read_parquet(root / "player_box.parquet")
    first = plays.filter("is_field_goal").head(1)
    shooter = players.filter(
        (pl.col("game_id") == first["game_id"][0]) & (pl.col("athlete_id") == first["shooter_player_id"][0])
    )
    truth = _shot_flags(plays, teams, players)
    for damaged in (
        pl.concat([players, shooter]),
        players.with_columns(
            did_not_play=pl.col("did_not_play")
            | ((pl.col("game_id") == first["game_id"][0]) & (pl.col("athlete_id") == first["shooter_player_id"][0]))
        ),
    ):
        result = _shot_flags(plays, teams, damaged)
        assert result["teams"] == truth["teams"]
        assert result["players"]["ambiguous_or_missing_box"] == 1
    absent = _shot_flags(plays.drop("shooter_player_id"), teams, players)
    assert absent["players"]["status"] == "unavailable" and absent["teams"] == truth["teams"]


def test_anonymous_attempts_separate_passer_and_missing_primary(tmp_path):
    result = audit(*_bundle(tmp_path))["shot_flags"]["anonymous"]
    assert result["attempts"] == 66 and result["points"] == 41
    assert result["no_primary"] == 65 and result["passer_only"] == 1
    assert result["conflicts"][0]["game_play_number"] == 408
    from tools.validation.basketball_readback import _anonymous

    assert result["group_count"] == len(result["groups"])
    attempts = (
        pl.read_parquet(CAPTURE / "mbb_pbp.parquet")
        .filter(pl.col("points_attempted") > 0)
        .head(24)
        .with_columns(
            valid=pl.lit(True), shooter_player_id=pl.lit(None, dtype=pl.Int64), game_id=pl.int_range(1, pl.len() + 1)
        )
    )
    capped = _anonymous(attempts)
    assert capped["group_count"] == 24 and len(capped["groups"]) == 20
    assert sum(x["attempts"] for x in result["groups"]) == 66
    assert {x["team_id"] for x in result["groups"]} == {3155}


def test_shot_residuals_split_long_attempts_and_preserve_nulls(tmp_path):
    from tools.validation.basketball_readback import _shot_flags

    _, _, folder = _bundle(tmp_path)
    plays = pl.read_parquet(folder / "pbp.parquet")
    box = pl.read_parquet(folder / "player_box.parquet")
    result = _shot_flags(plays, players=box)["players"]["residuals"]
    assert result["shortfall"] == dict(
        two_made=14, two_missed=19, three_made=1, three_missed=19, free_made=12, free_missed=2
    )
    assert sum(result["excess"].values()) == result["excess"]["two_made"] == 1
    assert not result["invalid_or_incomplete"]
    damaged = box.with_columns(
        free_throws_made=pl.when(pl.col("athlete_id") != 5324870).then(pl.col("free_throws_made"))
    )
    bad = _shot_flags(plays, players=damaged)["players"]["residuals"]
    assert bad["invalid_or_incomplete"] == 1 and bad["shortfall"]["three_made"] == 0


def test_anonymous_candidates_block_missing_coverage_and_assist_conflicts(tmp_path):
    from tools.validation.basketball_readback import _shot_flags

    _, _, folder = _bundle(tmp_path)
    plays = pl.read_parquet(folder / "pbp.parquet")
    box = pl.read_parquet(folder / "player_box.parquet")

    def report(events, players):
        return _shot_flags(events, players=players)["players"]["residuals"]["candidates"]

    result = report(plays, box)
    assert (result["traced"], result["unique"], result["ambiguous"], result["blocked"]) == (66, 1, 65, 0)
    assert result["examples"][0]["play"] == 408 and result["examples"][0]["athlete_id"] == 5324870
    assert report(plays.reverse(), box.reverse()) == result
    player = box.filter(pl.col("athlete_id") == 5324870)
    assert report(plays, pl.concat([box, player]))["blocked"] == 66
    assert report(plays, box.filter(pl.col("athlete_id") != 5324870))["blocked"] == 66
    conflict = plays.with_columns(
        assist_player_id=pl.when(pl.col("game_play_number") == 408).then(5324870).otherwise(pl.col("assist_player_id"))
    )
    assert report(conflict, box)["blocked"] == 1


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_consecutive_scoring_evidence(tmp_path, league):
    from tools.validation.basketball_readback import _shot_flags

    _, _, folder = _bundle(tmp_path, league)
    plays = pl.read_parquet(folder / "pbp.parquet")

    def pairs(rows):
        return _shot_flags(rows)["consecutive"]

    refs = pairs(plays)
    assert refs["pairs"] == (8 if league == "wbb" else 0)
    if league != "wbb":
        return
    assert refs == pairs(plays.reverse())
    assert sum(x["second_points"] for x in refs["second_by_side"]) == 18
    first = refs["sample"][0]
    assert (first["prior_game_play_number"], first["game_play_number"]) == (257, 258)
    assert first["away_score"] == first["prior_away_score"] == 37
    event = pl.col("id") == first["prior_id"]
    assert pairs(plays.filter(~event))["pairs"] == 7
    assert pairs(pl.concat([plays, plays.filter(event)]))["pairs"] == 7
    assert pairs(plays.drop("period_number"))["status"] == "unavailable"


def test_score_dips_do_not_bridge_missing_or_scoring_plays(tmp_path):
    from tools.validation.basketball_readback import _score_dips

    _, _, folder = _bundle(tmp_path, "wbb")
    full = pl.read_parquet(folder / "pbp.parquet")
    # Three additional reversals swap scores across sides and are not simple dips.
    assert _score_dips(full)["windows"] == 23
    plays = full.filter((pl.col("game_id") == 401806600) & pl.col("game_play_number").is_between(35, 38))
    row = _score_dips(plays.reverse())["sample"][0]
    assert (row["start"], row["restore"], row["home_loss"], row["away_loss"]) == (36, 38, 2, 0)
    event = pl.col("game_play_number") == 37
    for bad in (
        plays.filter(~event),
        pl.concat([plays, plays.filter(event)]),
        plays.with_columns(scoring_play=event),
        plays.with_columns(period_number=pl.when(event).then(2).otherwise(1)),
        plays.with_columns(home_score=pl.when(~event).then(pl.col("home_score"))),
    ):
        assert not _score_dips(bad)["windows"]


def test_period_credit_breakdown_and_missing_evidence(tmp_path):
    from tools.validation.basketball_readback import _period_credits

    plan, schedule, folder = _bundle(tmp_path, "wbb")
    result = audit(plan, schedule, folder)["period_credits"]
    assert result["differences"] == 2 and result["compared"] == 8
    assert [
        (x["period_number"], x["home_marked"] - x["home_change"], x["away_marked"] - x["away_change"])
        for x in result["sample"]
    ] == [(3, 19, 8), (4, 4, 6)]
    games = pl.read_parquet(schedule)
    plays = pl.read_parquet(folder / "pbp.parquet")
    first = (pl.col("game_id") == 401806600) & (pl.col("game_play_number") == 38)
    assert _period_credits(games, plays.filter(~first))["excluded_games"] == 1
    damaged = plays.with_columns(scoring_play=pl.when(~first).then(pl.col("scoring_play")))
    assert _period_credits(games, damaged)["unverified_periods"] == 1
    assert _period_credits(games, plays.reverse()) == result


def test_refocus_credit_samples_preserves_entire_season_verdict(tmp_path):
    plan, schedule, release = _bundle(tmp_path, "wbb")
    argv = [
        "--manifest",
        str(plan),
        "--schedule",
        str(schedule),
        "--releases",
        str(release),
        "--review-game",
        "401806600",
    ]
    out = tmp_path / "good.json"
    assert main([*argv, "--out", str(out)]) == 0
    full = json.loads(out.read_bytes())
    detail = full["game_review"]
    assert full["finals"] == 2 and detail["final"]["game_id"] == 401806600
    assert detail["credits"]["period_credits"]["compared"] == 4
    assert full["period_credits"]["compared"] == 8
    with pytest.raises(ValueError, match="scheduled final"):
        audit(plan, schedule, release, review_game=1)
    path = release / "pbp.parquet"
    plays = pl.read_parquet(path)
    plays.filter(pl.col("game_id") == 401806600).write_parquet(path)
    assert main([*argv, "--out", str(tmp_path / "partial.json")]) == 2
    plays.filter(pl.col("game_id") != 401806600).write_parquet(path)
    missing = audit(plan, schedule, release, review_game=401806600)["game_review"]
    assert missing["credits"] is None and missing["missing"] == ["pbp"]


def test_optional_credit_gate_preserves_release_exit_precedence(tmp_path):
    plan, schedule, release = _bundle(tmp_path, "wbb")
    argv = ["--manifest", str(plan), "--schedule", str(schedule), "--releases", str(release), "--fail-on-credit-review"]
    out = tmp_path / "credit.json"
    assert main([*argv, "--out", str(out)]) == 1
    result = json.loads(out.read_bytes())
    assert result["status"] == "clean" and result["credit_review"]["required"]
    assert "period_credits" in result["credit_review"]["review"]
    assert "player_credit_totals" in result["credit_review"]["review"]
    path = release / "pbp.parquet"
    pl.read_parquet(path).drop("scoring_play").write_parquet(path)
    changed = tmp_path / "changed.json"
    assert main([*argv, "--out", str(changed)]) == 2
    assert "score_credits" in json.loads(changed.read_bytes())["credit_review"]["unavailable"]
    expected = json.loads(plan.read_bytes())
    expected["files"]["pbp"]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    plan.write_text(json.dumps(expected))
    assert main([*argv, "--out", str(tmp_path / "missing.json")]) == 1


@pytest.mark.parametrize("league", ["wbb", "mbb", "nba", "wnba"])
def test_scoreboard_provenance_separates_rebuilt_markers(tmp_path, league):
    from tools.validation.basketball_readback import _score_origin

    plan, schedule, folder = _bundle(tmp_path, league)
    result = audit(plan, schedule, folder)["score_origin"]
    assert result["provider_games"] == int(league == "wbb")
    assert result["rebuilt_games"] == 2 - result["provider_games"]
    if league != "wbb":
        return
    assert result["review"][0]["game_id"] == 401806600 and result["review"][0]["provider"] == 544
    frame = pl.read_parquet(folder / "pbp.parquet")
    one = (pl.col("game_id") == 401806600) & (pl.col("game_play_number") == 1)
    for value, field in (("rebuilt", "mixed_games"), ("unsupported", "unknown_games"), (None, "unknown_games")):
        data = frame.with_columns(score_source=pl.when(one).then(pl.lit(value)).otherwise(pl.col("score_source")))
        assert _score_origin(data)[field] == 1
    assert _score_origin(frame.drop("score_source"))["status"] == "unavailable"


def test_paired_clocks_trace_score_revisions_without_reordering(tmp_path):
    from tools.validation.basketball_readback import _consecutive_scores

    plan, schedule, folder = _bundle(tmp_path, "wbb")
    clocks = audit(plan, schedule, folder)["shot_flags"]["consecutive"]["timing"]
    assert (clocks["reversed"], clocks["same"], clocks["forward"], clocks["unknown"]) == (6, 1, 1, 0)
    assert clocks["sample"][0]["elapsed_us"] == 1000000
    plays = pl.read_parquet(folder / "pbp.parquet")
    invalid = plays.with_columns(wallclock=pl.lit("not-a-time"))
    assert _consecutive_scores(invalid)["timing"]["unknown"] == 8
    assert _consecutive_scores(plays.drop("wallclock"))["timing"]["status"] == "unavailable"
