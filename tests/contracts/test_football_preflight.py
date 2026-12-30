"""Read-only projections of December 2026 published football captures.

The fixtures contain ESPN final summaries, CFBD play_by_play_2024 game 401643737,
2014-26 scoring audit counts, 2006-26 paired WAR group summaries and the
sportsdataverse entries from CFB DATA #228 and NFL DATA 45494bcc uv.lock.
The installed metadata captures an earlier local producer environment.
Failure cases drop or duplicate real rows rather than invent game data.
"""

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import football_preflight as audit
from tools.validation import nfl_rebuild

DATA = Path(__file__).parent / "fixtures" / "football_preflight"


def test_first_quarter_capture_does_not_recover_a_game() -> None:
    finals = {r["game_id"]: r for r in audit._rows(DATA / "finals.csv", "game_id")}
    plays = pl.read_csv(DATA / "plays.csv")
    row = finals["401643737"]
    assert audit._sequence(row, plays) == ["end_marker", "final_score", "period_coverage"]
    assert audit._sequence(finals["401778314"], plays.clear()) == ["no_plays"]
    # File order is not game order. Negative play IDs are valid.
    assert audit._sequence(row, plays.reverse()) == audit._sequence(row, plays)
    repeated = pl.concat([plays, plays.head(1)])
    assert {"ordinal", "row_count", "play_ids"} <= set(audit._sequence(row, repeated))
    assert "team_identity" in audit._sequence(finals["401628396"], plays)


def test_reject_fractional_play_keys_and_clocks() -> None:
    row = next(r for r in audit._rows(DATA / "finals.csv", "game_id") if r["game_id"] == "401643737")
    plays = pl.read_csv(DATA / "plays.csv").with_columns(
        pl.col("id_play") + 0.5,
        pl.col("clock_seconds") + 0.5,
        pl.col("play_type").replace("Timeout", " "),
    )
    assert {"clock", "play_ids", "missing_type"} <= set(audit._sequence(row, plays))


def test_scoring_exceptions_are_not_2026_feed_changes() -> None:
    result = audit._clocks(DATA / "seasons.csv")
    assert result["history"]["exact_after"] == 27751
    assert result["history"]["matched_different"] == 169
    assert result["history"]["unmatched"] == 25
    assert result["control_2026"]["oracle_feed_diff"] == 5


def test_reject_scoring_seasons_exchanged_without_changing_totals(tmp_path: Path) -> None:
    rows = (DATA / "seasons.csv").read_text().splitlines()
    path = tmp_path / "seasons.csv"
    rows[1], rows[2] = "2014" + rows[2][4:], "2015" + rows[1][4:]
    path.write_text("\n".join(rows))
    with pytest.raises(ValueError, match="inconsistent evidence in 2014"):
        audit._clocks(path)


def test_reject_control_with_oracle_differences_relabelled_as_unavailable(tmp_path: Path) -> None:
    capture = (DATA / "seasons.csv").read_text()
    path = tmp_path / "seasons.csv"
    path.write_text(capture.replace(",1983,6,1,", ",1983,1,6,"))
    with pytest.raises(ValueError, match="inconsistent evidence in 2026"):
        audit._clocks(path)


def test_reject_duplicate_and_truncated_season_reports(tmp_path: Path) -> None:
    rows = (DATA / "seasons.csv").read_text().splitlines()
    path = tmp_path / "seasons.csv"
    path.write_text("\n".join([*rows, rows[-1]]))
    with pytest.raises(ValueError, match="duplicate"):
        audit._clocks(path)
    path.write_text("\n".join(rows[:-1]))
    with pytest.raises(ValueError, match="incomplete"):
        audit._clocks(path)


def test_preserve_independent_results_with_partial_inputs(tmp_path: Path) -> None:
    report = audit.assess(tmp_path, clocks=DATA)
    assert report["status"] == "invalid"
    assert set(report["checks"]) == {"nfl_scoring"}
    assert "nfl_ratings" in report["errors"]
    assert "cfb_coverage" in report["errors"]


def test_war_detects_material_changes_and_separates_roundoff() -> None:
    groups = audit._war(DATA / "war.csv")["collapsed"]
    assert [(r["year"], r["group"], r["component"], r["players"]) for r in groups] == [
        (2021, "QB", "air", 79),
        (2023, "QB", "yac", 80),
    ]


def test_reject_war_groups_that_do_not_partition_the_same_players(tmp_path: Path) -> None:
    capture = (DATA / "war.csv").read_text()
    path = tmp_path / "war.csv"
    path.write_text(capture.replace(",QB,72,", ",QB,71,", 1))
    with pytest.raises(ValueError, match="inconsistent WAR sample in 2006"):
        audit._war(path)
    path.write_text(capture.replace(",497,", ",498,"))
    with pytest.raises(ValueError, match="incomplete WAR groups in 2006"):
        audit._war(path)


def test_pins_are_league_specific() -> None:
    assert audit._lock(DATA / "cfb-data.toml", audit.CFB_PIN) == audit.CFB_PIN
    assert audit._lock(DATA / "nfl-data.toml", audit.NFL_PIN) == audit.NFL_PIN
    with pytest.raises(ValueError, match="expected exactly one"):
        audit._lock(DATA / "cfb-data.toml", audit.NFL_PIN)


@pytest.mark.parametrize(
    ("values", "valid"),
    [
        pytest.param(["9/22", "116", "5.3", "1", "1", "2-12", "54.3"], True, id="340126035-8416"),
        pytest.param(["26/40", "327", "8.2", "2", "1", "4-23", "60.4"], False, id="330908014-4459"),
        pytest.param(["0/1", "0", "0.0", "0", "0", "0-0", "0.1", "39.6"], True, id="330908020-14151"),
        pytest.param(["34/62", "362", "5.8", "2", "2", "4-27", "32.1", "47.9"], False, id="330905007-11252"),
    ],
)
def test_original_2013_passing_rows(values: list[str], valid: bool) -> None:
    assert audit._rating(values) is valid


@pytest.mark.parametrize("year", ["bad-year", "2030", "2026 ", "2013", "02026"])
def test_non_scoring_rejects_corrupt_control_year(tmp_path: Path, year: str) -> None:
    # Change only the year in the actual published comparison counts.
    capture = DATA / "non-scoring-clocks.csv"
    assert audit._non_scoring(capture)["control_late"] > 0
    path = tmp_path / capture.name
    path.write_text(capture.read_text().replace("2026,", year + ",", 1))
    with pytest.raises(ValueError):
        audit._non_scoring(path)


def test_reject_relabelled_rare_non_scoring_category(tmp_path: Path) -> None:
    capture = (DATA / "non-scoring-clocks.csv").read_text()
    path = tmp_path / "non-scoring-clocks.csv"
    path.write_text(capture.replace("2015,unknown,", "2015,extra_point,"))
    with pytest.raises(ValueError, match="incomplete non-scoring panel"):
        audit._non_scoring(path)


def test_reject_ambiguous_producer_metadata(tmp_path: Path) -> None:
    info = tmp_path / "sportsdataverse-0.2.0.dist-info"
    info.mkdir()
    path = info / "direct_url.json"
    capture = (DATA / "nfl-install.json").read_text()
    actual = "ebb9d9fd88c9dd4f93f5ff4570c0e21f513c0299"
    path.write_text(capture.replace('"commit_id":', f'"commit_id": "{audit.NFL_PIN}", "commit_id":'))
    with pytest.raises(ValueError, match="duplicate installation metadata"):
        audit._installed_nfl(tmp_path, actual)
    path.write_text(capture.replace('"vcs_info":', '"dir_info": {}, "vcs_info":'))
    with pytest.raises(ValueError, match="origin"):
        audit._installed_nfl(tmp_path, actual)


def test_producer_install_must_match_the_reviewed_revision(tmp_path: Path) -> None:
    info = tmp_path / "sportsdataverse-0.2.0.dist-info"
    info.mkdir()
    stale = (DATA / "nfl-install.json").read_bytes()
    (info / "direct_url.json").write_bytes(stale)
    actual = "ebb9d9fd88c9dd4f93f5ff4570c0e21f513c0299"
    assert audit._installed_nfl(tmp_path, actual) == actual
    with pytest.raises(ValueError, match="does not match"):
        audit._installed_nfl(tmp_path, audit.NFL_PIN)
    assert "nfl_installed_pin" in audit.assess(tmp_path, nfl_install=tmp_path)["errors"]
    (info / "direct_url.json").write_bytes(stale.replace(b"sportsdataverse-py", b"other"))
    with pytest.raises(ValueError, match="origin"):
        audit._installed_nfl(tmp_path, actual)
    (tmp_path / "sportsdataverse-0.1.0.dist-info").mkdir()
    with pytest.raises(ValueError, match="exactly one"):
        audit._installed_nfl(tmp_path, actual)


def test_clock_snapshot_cannot_be_relabelled_to_a_newer_producer(tmp_path: Path) -> None:
    capture = (DATA / "seasons.csv").read_text()
    file = tmp_path / "seasons.csv"
    file.write_text(capture.replace(audit.CLOCK_PIN, audit.NFL_PIN, 1))
    with pytest.raises(ValueError, match="inconsistent evidence"):
        audit._clocks(file)


def test_war_separates_group_zero_changes_from_material_collapses() -> None:
    result = audit._war(DATA / "war.csv")
    changes = {
        (r["year"], r["group"], r["component"]): (r["previous_zero"], r["current_zero"])
        for r in result["zero_count_changes"]
    }
    assert changes[2021, "QB", "air"] == (28, 79)
    assert changes[2022, "QB", "air"] == (26, 83)  # already near zero
    assert changes[2023, "QB", "yac"] == (25, 80)
    assert changes[2025, "QB", "air"] == (79, 24)  # fewer zeroes


def test_effects_require_a_complete_identified_qb_panel(tmp_path: Path) -> None:
    # Zero the 2015 oracle's QB air WAR to exercise the collapsed-component path.
    oracle = Path(__file__).parents[1] / "nfl" / "fixtures" / "nfl_player_war" / "golden_nflwar_2015.csv"
    qb = pl.col("position") == "QB"
    frame = pl.read_csv(oracle, null_values="NA", infer_schema_length=None).select(
        "position",
        player_id="Player_ID_Name",
        season=pl.lit(2015),
        pass_attempts="Pass_Attempts",
        air_war=pl.when(qb).then(0.0).otherwise("air_WAR"),
        air_ipa="air_iPA",
    )
    row = next(
        r
        for r in audit._rows(DATA / "war.csv", "year", "component", "group")
        if (r["year"], r["component"], r["group"]) == ("2015", "air", "QB")
    )
    path = tmp_path / "nfl_player_war_2015.parquet"

    def read(panel: pl.DataFrame) -> dict:
        panel.write_parquet(path)
        row["published_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        return audit._effects(tmp_path, row)

    measured = read(frame)
    assert measured["active_qbs_with_nonzero_effect"] == measured["qbs_with_attempts"] == 72
    assert measured["unpaired_players"] == 0
    with pytest.raises(ValueError, match="fewer players"):
        read(frame.filter(qb))
    for key in ("position", "player_id"):
        with pytest.raises(ValueError, match="player-season"):
            read(frame.with_columns((pl.col(key) + " ").alias(key)))
    with pytest.raises(ValueError, match="player-season"):
        read(frame.with_columns(season=pl.col("season").cast(pl.Float64)))
    with pytest.raises(ValueError, match="non-numeric"):
        read(frame.with_columns(air_war=pl.lit(False)))
    for value in (None, float("nan")):
        broken = (
            pl.when(pl.col("player_id") == frame.filter(~qb)["player_id"][0]).then(pl.lit(value)).otherwise("air_war")
        )
        with pytest.raises(ValueError, match="incomplete non-QB"):
            read(frame.with_columns(air_war=broken))
    with pytest.raises(ValueError, match="player-season"):
        read(frame.with_columns(season=pl.lit(2014)))
    with pytest.raises(ValueError, match="player-season"):
        read(frame.with_columns(player_id=pl.when(~qb).then("player_id")))
    with pytest.raises(ValueError, match="opportunities"):
        read(frame.with_columns(pass_attempts=pl.when(pl.col("pass_attempts") != 250).then("pass_attempts")))


_RELEASE = Path(__file__).parents[1] / "fixtures" / "nfl_producer_twins" / "rebuild_2024_slice.parquet"


def test_compare_marks_cell_loss_separately_from_play_loss(tmp_path: Path) -> None:
    meta = pl.read_parquet_metadata(_RELEASE)
    path = tmp_path / _RELEASE.name
    frame = pl.read_parquet(_RELEASE)
    target = (pl.col("game_id") == "2024_01_HOU_IND") & (pl.col("play_id") == 3367)
    changed = frame.head(5).with_columns(wp=pl.when(~target).then("wp"))
    changed.write_parquet(path, metadata=meta)
    report = nfl_rebuild.compare(_RELEASE, path, meta["processing_version"])
    assert report["summary"]["games"]["2024_17_DEN_CIN"]["removed"] == 1
    assert report["summary"]["fields"]["wp"]["lost"] == 1
    restored = nfl_rebuild.compare(path, _RELEASE, meta["processing_version"])
    assert restored["summary"]["fields"]["wp"]["filled"] == 1
    assert restored["summary"]["games"]["2024_17_DEN_CIN"]["added"] == 1


def test_compare_rejects_stale_game_keys_despite_current_season_metadata(tmp_path: Path) -> None:
    meta = pl.read_parquet_metadata(_RELEASE)
    path = tmp_path / _RELEASE.name
    frame = pl.read_parquet(_RELEASE).with_columns(pl.col("game_id").str.replace("2024", "2023"))
    frame.write_parquet(path, metadata=meta)
    with pytest.raises(ValueError, match="after: missing game ID or game key"):
        nfl_rebuild.compare(_RELEASE, path, meta["processing_version"])


def test_compare_checks_the_whole_capture_not_just_the_stamp(tmp_path, monkeypatch, capsys) -> None:
    before, after = tmp_path / "before.json", tmp_path / "after.json"
    actual = json.loads((DATA / "nfl-install.json").read_bytes())["vcs_info"]["commit_id"]
    pins = {
        "sdv_py": actual,
        "producer": audit.NFL_PIN,
        "raw": audit.CLOCK_PIN,
        "version": "0.2.0",
        "schema_rev": 16,
        "punt_sha256": nfl_rebuild._APPROVED_PUNT,
    }
    pins["processing_version"] = nfl_rebuild._stamp(pins)
    staged = tmp_path / _RELEASE.name
    meta = {**pl.read_parquet_metadata(_RELEASE), "processing_version": pins["processing_version"]}
    pl.read_parquet(_RELEASE).write_parquet(staged, metadata=meta)
    command = ["nfl_rebuild", "compare", str(before), str(_RELEASE), str(staged), "--after-pins", str(after)]
    monkeypatch.setattr("sys.argv", command)
    before.write_text(json.dumps(pins))
    after.write_text(json.dumps(pins))
    assert nfl_rebuild.main() == 0
    assert json.loads(capsys.readouterr().out)["pins_rechecked"]
    for text in (
        json.dumps({**pins, "raw": audit.NFL_PIN}),
        json.dumps({**pins, "sdv_py": actual[:8] + audit.NFL_PIN[8:]}),
        '{"raw": "stale", ' + json.dumps(pins)[1:],
    ):
        after.write_text(text)
        with pytest.raises(SystemExit) as stopped:
            nfl_rebuild.main()
        assert stopped.value.code == 2
        assert not capsys.readouterr().out


@pytest.mark.parametrize("bad", ["2024_00_HOU_IND", "2024_999_HOU_IND", "2024_1_HOU_IND", "2024_01_HOU_HOU"])
def test_invalid_week_or_same_opponent_is_not_a_removed_game(tmp_path, bad):
    meta = pl.read_parquet_metadata(_RELEASE)
    path = tmp_path / _RELEASE.name
    rows = pl.read_parquet(_RELEASE).with_columns(pl.col("game_id").replace("2024_01_HOU_IND", bad))
    rows.write_parquet(path, metadata=meta)
    with pytest.raises(ValueError, match="after: missing game ID or game key"):
        nfl_rebuild.compare(_RELEASE, path, meta["processing_version"])


def test_season_swap_cannot_hide_in_a_complete_year_set() -> None:
    finals = {r["game_id"]: r for r in audit._rows(DATA / "finals.csv", "game_id")}
    plays = pl.read_csv(DATA / "plays.csv")
    older, newer = finals["401643737"], finals["401778314"]
    relabelled = plays.with_columns(year=pl.lit(int(newer["season"])))
    assert "season_identity" in audit._sequence(dict(older, season=newer["season"]), relabelled)
    assert "season_identity" in audit._sequence(dict(newer, season=older["season"]), plays.clear())


def test_cfb_score_path_follows_schools_through_kickoff() -> None:
    summary = next(r for r in audit._rows(DATA / "finals.csv", "game_id") if r["game_id"] == "401643737")
    plays = pl.read_csv(DATA / "plays.csv")
    at = pl.col("game_row_number")
    # Possession changes after the kickoff. Utah State's seven points move
    # to the defensive score column without any actual change in score.
    assert plays.filter(at == 23).select("def_pos_team", "def_pos_team_score").row(0) == ("Utah State", 7)
    lost = plays.with_columns(def_pos_team_score=pl.when(at == 23).then(0).otherwise("def_pos_team_score"))
    assert "score_reversal" in audit._sequence(summary, lost)

    def changed(ordinal: int, score: int | None) -> set[str]:
        frame = plays.with_columns(pos_team_score=pl.when(at == ordinal).then(score).otherwise("pos_team_score"))
        return set(audit._sequence(summary, frame))

    # Each mutation leaves the last row untouched. A final-only check misses these.
    assert "score_above_final" in changed(35, int(summary["home_score"]) + 1)
    assert "score_jump" in changed(34, 21)
    assert "touchdown_score" in changed(20, 0)
    for score in (6, 7, 8):
        assert "touchdown_score" not in changed(20, score)
    assert {"score", "touchdown_unverified"} <= changed(19, None)
    gap = audit._sequence(summary, plays.filter(at != 19))
    assert "touchdown_unverified" in gap and "touchdown_score" not in gap
    both = audit._sequence(summary, plays.filter((at < 20) | (at >= 34)))
    assert "touchdown_unverified" in both and "score_jump" not in both


@pytest.mark.parametrize(
    ("key", "counterpart"),
    [
        ("matched", "same"),
        ("unpaired", None),
        ("early", "same"),
        ("late", "same"),
        ("ordered_out", "within_30"),
        ("over_30", "within_30"),
    ],
)
def test_frozen_non_scoring_panel_rejects_offsetting_year_changes(tmp_path, key, counterpart):
    capture = DATA / "non-scoring-clocks.csv"
    baseline = audit._non_scoring(capture)
    assert baseline["by_season"]["2026"]["late"] == 81
    assert baseline["by_season"]["2014"]["ordered_out"] == 106
    rows = capture.read_text().splitlines()
    fields = rows[0].split(",")
    category = "unpaired" if key == "unpaired" else "pass"
    for year, delta in ((2014, 1), (2015, -1)):
        i = next(i for i, r in enumerate(rows) if r.startswith(f"{year},{category},"))
        values = dict(zip(fields, rows[i].split(","), strict=True))
        changed = "rows" if key in {"matched", "unpaired"} else key
        values[changed] = str(int(values[changed]) + delta)
        if counterpart:
            values[counterpart] = str(int(values[counterpart]) + (delta if key == "matched" else -delta))
        if key == "late":
            values["within_30"] = str(int(values["within_30"]) + delta)
        rows[i] = ",".join(values.values())
    path = tmp_path / capture.name
    path.write_text("\n".join(rows))
    with pytest.raises(ValueError, match=f"{key} changed in 2014"):
        audit._non_scoring(path)


@pytest.mark.parametrize(
    ("ordinal", "offense", "defense", "kind", "issue"),
    [
        (20, 5, 0, None, "unexplained_score_step"),
        (20, 7, 2, None, "both_teams_scored"),
        (20, 7, 0, "Field Goal Good", "field_goal_score"),
        (40, 3, 14, None, "administrative_score_change"),
        (39, 3, 14, None, "incomplete_pass_score"),
    ],
)
def test_scoring_reviews_keep_exact_consecutive_rows(ordinal, offense, defense, kind, issue):
    summary = next(r for r in audit._rows(DATA / "finals.csv", "game_id") if r["game_id"] == "401643737")
    at = pl.col("game_row_number") == ordinal
    plays = pl.read_csv(DATA / "plays.csv").with_columns(
        pos_team_score=pl.when(at).then(offense).otherwise("pos_team_score"),
        def_pos_team_score=pl.when(at).then(defense).otherwise("def_pos_team_score"),
    )
    if kind:
        plays = plays.with_columns(play_type=pl.when(at).then(pl.lit(kind)).otherwise("play_type"))
    samples = {}
    assert issue in audit._sequence(summary, plays, samples=samples)
    assert samples[issue][0] == ordinal
    missing = {}
    audit._sequence(summary, plays.filter(pl.col("game_row_number") != ordinal - 1), samples=missing)
    assert ordinal not in missing.get(issue, [])
    assert not audit._score_step("Rushing Touchdown", 6, 2)
    assert not audit._score_step("Field Goal Good", 3, 0)
