"""Read-only projections of December 2026 published football captures.

The fixtures contain ESPN final summaries, CFBD play_by_play_2024 game 401643737,
2014-26 scoring audit counts, 2006-26 paired WAR group summaries and the
sportsdataverse entries from CFB DATA #228 and NFL DATA 45494bcc uv.lock.
The installed metadata captures an earlier local producer environment.
Failure cases drop or duplicate real rows rather than invent game data.
"""

from pathlib import Path

import polars as pl
import pytest

from tools.validation import football_preflight as audit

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
