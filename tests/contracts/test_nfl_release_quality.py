"""Use the captured 2024 NFL producer and release slices for independent checks of each file."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import nfl_rebuild

_ROOT = Path(__file__).parents[1] / "fixtures" / "nfl_producer_twins"
_SLICE = _ROOT / "rebuild_2024_slice.parquet"
_META = pl.read_parquet_metadata(_SLICE)
_STAMP = _META["processing_version"]


@pytest.fixture
def opening() -> pl.DataFrame:
    return pl.read_parquet(_ROOT / "nfl_model_pbp_2024.parquet", n_rows=5)


def _check_same(frame: pl.DataFrame, tmp_path: Path) -> dict:
    path = tmp_path / "panel.parquet"
    frame.write_parquet(path, metadata=_META)
    report = nfl_rebuild.compare(path, path, _STAMP)
    assert report["plays"] == []
    assert report["quality"]["before"] == report["quality"]["after"]
    json.dumps(report, allow_nan=False)
    return report


def test_independent_schedule_exposes_a_game_missing_from_both_files(tmp_path: Path) -> None:
    frame = pl.read_parquet(_SLICE)
    expected = tmp_path / "finals.txt"
    expected.write_text("\n".join(frame["game_id"].unique()), encoding="utf-8-sig")
    partial = tmp_path / "partial.parquet"
    frame.filter(pl.col("game_id") != "2024_17_DEN_CIN").write_parquet(partial, metadata=_META)
    report = nfl_rebuild.compare(partial, partial, _STAMP, expected_games=expected)
    assert report["plays"] == []
    assert report["review_required"]
    assert report["coverage"]["schedule"]["missing"] == ["2024_17_DEN_CIN"]
    assert report["coverage"]["schedule"]["unexpected"] == []
    restored = nfl_rebuild.compare(partial, _SLICE, _STAMP, expected_games=expected)
    assert restored["coverage"]["schedule"]["missing"] == []
    assert restored["coverage"]["added"] == ["2024_17_DEN_CIN"]
    assert restored["coverage"]["games"] == [3, 4]


@pytest.mark.parametrize("text", ["", "2024_01_ARI_BUF\n2024_01_ARI_BUF", "2023_01_ARI_BUF", "2024_01_ARI_BUF\n\n"])
def test_invalid_final_lists_cannot_establish_coverage(tmp_path: Path, text: str) -> None:
    expected = tmp_path / "finals.txt"
    expected.write_text(text)
    with pytest.raises(ValueError, match="schedule|expected game"):
        nfl_rebuild.compare(_SLICE, _SLICE, _STAMP, expected_games=expected)


def test_lost_plays_are_distinct_from_an_entire_missing_game(tmp_path: Path) -> None:
    partial = tmp_path / "partial.parquet"
    pl.read_parquet(_SLICE).filter((pl.col("game_id") != "2024_17_DEN_CIN") & (pl.col("play_id") != 61)).write_parquet(
        partial, metadata=_META
    )
    report = nfl_rebuild.compare(_SLICE, partial, _STAMP)
    assert report["coverage"]["removed"] == ["2024_17_DEN_CIN"]
    assert report["coverage"]["changed_counts"] == {"2024_01_ARI_BUF": [2, 1]}
    assert report["coverage"]["schedule"] is None


def test_opening_kickoff_and_unscored_fields_are_not_defects(opening: pl.DataFrame, tmp_path: Path) -> None:
    report = _check_same(opening, tmp_path)
    assert not report["review_required"]
    quality = report["quality"]["after"]
    assert "away_team" in quality["absent_columns"]
    assert quality["valid_model_values"]["wp"] == 5
    assert quality["valid_model_values"]["cpoe"] == 2


def test_identity_does_not_depend_on_a_change(opening: pl.DataFrame, tmp_path: Path) -> None:
    bad = opening.with_columns(week=pl.lit(True), home_team=pl.col("posteam"), defteam=pl.col("posteam"))
    report = _check_same(bad, tmp_path)
    assert report["review_required"]
    quality = report["quality"]["after"]
    assert quality["issues"] == {"week": 5, "home_team": 5, "same_side": 4}
    assert quality["affected_games"] == {"2024_01_ARI_BUF": 5}
    assert len(quality["examples"]["week"]) == 3


@pytest.mark.parametrize(
    ("key", "value", "issue"),
    [
        ("qtr", 0, "qtr"),
        ("qtr", 99, "qtr"),
        ("half_seconds_remaining", 1799, "clock_disagreement"),
        ("game_seconds_remaining", 3601, "game_seconds_remaining"),
        ("half_seconds_remaining", 1799.5, "half_seconds_remaining"),
        ("game_seconds_remaining", None, "game_seconds_remaining"),
        ("wp", float("nan"), "wp"),
        ("xpass", 1.01, "xpass"),
        ("epa", float("inf"), "epa"),
        ("cpoe", -101.0, "cpoe"),
        ("posteam", "NO", "posteam"),
    ],
)
def test_clock_and_model_issues_keep_the_play_key(
    opening: pl.DataFrame, tmp_path: Path, key: str, value: object, issue: str
) -> None:
    bad = opening.with_columns(pl.when(pl.col("play_id") == 61).then(pl.lit(value)).otherwise(pl.col(key)).alias(key))
    report = _check_same(bad, tmp_path)
    assert report["review_required"]
    assert report["quality"]["after"]["examples"][issue] == [{"game_id": "2024_01_ARI_BUF", "play_id": 61}]


def test_game_without_win_probabilities_needs_review_even_when_unchanged(tmp_path: Path) -> None:
    frame = pl.read_parquet(_SLICE)
    missing = frame.with_columns(wp=pl.when(pl.col("game_id") != "2024_01_ARI_BUF").then("wp"))
    report = _check_same(missing, tmp_path)
    assert report["review_required"]
    assert report["quality"]["after"]["no_valid_wp"] == ["2024_01_ARI_BUF"]
    assert _check_same(frame.drop("wp"), tmp_path)["review_required"]


@pytest.fixture
def overtime() -> pl.DataFrame:
    return pl.read_parquet(_ROOT / "nfl_model_pbp_2024.parquet").filter(
        (pl.col("game_id") == "2024_01_LA_DET") & (pl.col("play_id") >= 4265)
    )


def test_overtime_wp_keeps_unscored_end_markers_separate(overtime, tmp_path):
    report = _check_same(overtime, tmp_path)
    assert not report["review_required"]
    assert report["quality"]["after"]["overtime_wp"] == {"2024_01_LA_DET": {"scored": 9, "unclassified": 1}}


@pytest.mark.parametrize("value", [None, float("nan"), -1.0])
def test_regulation_cannot_hide_a_failed_overtime_model(overtime, tmp_path, value):
    failed = overtime.with_columns(wp=pl.when(pl.col("qtr") == 5).then(pl.lit(value)).otherwise("wp"))
    report = _check_same(failed, tmp_path)
    quality = report["quality"]["after"]
    assert report["review_required"] and not quality["no_valid_wp"]
    assert quality["no_valid_overtime_wp"] == ["2024_01_LA_DET"]
    assert quality["overtime_wp"]["2024_01_LA_DET"]["missing" if value is None else "invalid"] == 9


def test_partial_overtime_gap_and_missing_play_type_are_visible(overtime, tmp_path):
    damaged = overtime.with_columns(wp=pl.when(pl.col("play_id") != 4368).then("wp"))
    report = _check_same(damaged, tmp_path)
    assert report["review_required"]
    quality = report["quality"]["after"]
    assert not quality["no_valid_overtime_wp"]
    assert quality["examples"]["missing_overtime_wp"] == [{"game_id": "2024_01_LA_DET", "play_id": 4368}]
    assert _check_same(overtime.drop("play_type"), tmp_path)["quality"]["after"]["issues"]["overtime_play_type"] == 10


@pytest.mark.parametrize(
    ("field", "changed", "flag"),
    [
        ("season_type", "POST", "season_type"),
        ("game_seconds_remaining", 601, "game_seconds_remaining"),
        ("half_seconds_remaining", 900, "half_seconds_remaining"),
        ("quarter_seconds_remaining", 601, "quarter_seconds_remaining"),
        ("half_seconds_remaining", 599, "clock_disagreement"),
    ],
)
def test_overtime_cannot_reuse_a_regulation_clock(overtime, tmp_path, field, changed, flag):
    kickoff = overtime.filter(play_id=4285)
    assert kickoff["half_seconds_remaining"].item() == kickoff["game_seconds_remaining"].item() == 600
    damaged = kickoff.with_columns(pl.lit(changed).alias(field))
    report = _check_same(damaged, tmp_path)
    assert report["review_required"]
    assert report["quality"]["after"]["issues"] == {flag: 1}


def test_overtime_clock_absence_and_partial_projection(overtime, tmp_path):
    kickoff = overtime.filter(play_id=4285)
    projected = kickoff.drop("half_seconds_remaining")
    assert not _check_same(projected, tmp_path)["review_required"]
    report = _check_same(projected.drop("game_seconds_remaining"), tmp_path)
    assert report["quality"]["after"]["issues"] == {"missing_overtime_clock": 1}


def test_2024_wildcard_does_not_use_regular_season_classification(tmp_path):
    game = pl.read_parquet(_ROOT / "nfl_model_pbp_2024.parquet").filter(game_id="2024_19_DEN_BUF").head(3)
    assert game["season_type"].to_list() == ["POST"] * 3
    assert not _check_same(game, tmp_path)["review_required"]
    wrong = _check_same(game.with_columns(season_type=pl.lit("REG")), tmp_path)
    assert wrong["quality"]["after"]["issues"] == {"season_type": 3}


@pytest.mark.parametrize(
    ("key", "bad", "issue"),
    [
        ("fixed_drive", False, "fixed_drive"),
        ("down", 5, "down"),
        ("down", None, "missing_snap_down"),
        ("ydstogo", 0, "ydstogo"),
        ("yardline_100", 0, "yardline_100"),
        ("yardline_100", 1, "distance_beyond_goal"),
    ],
)
def test_scrimmage_evidence_uses_only_live_snaps(opening, tmp_path, key, bad, issue):
    plays = opening.with_columns(pl.lit(bad).alias(key))
    result = _check_same(plays, tmp_path)["quality"]["after"]
    assert result["issues"] == {issue: 3}
    assert len(result["examples"][issue]) == 3


def test_captured_try_distances_and_absent_columns_do_not_invent_a_down():
    from tools.validation.nfl_rebuild import _snap_issues

    plays = pl.read_parquet(_ROOT / "nfl_model_pbp_2024.parquet").filter(
        pl.col("play_type").is_in(["pass", "run", "qb_kneel", "qb_spike"])
    )
    assert plays.height == 35562 and plays["down"].null_count() == 148
    assert all(
        not _snap_issues(r)
        for r in plays.select("play_type", "fixed_drive", "down", "ydstogo", "yardline_100").iter_rows(named=True)
    )
    assert not _snap_issues(plays.select("play_type").row(0, named=True))


@pytest.mark.parametrize(("flag", "bad"), [("shotgun", 2), ("no_huddle", -1), ("qb_dropback", None), ("success", 0.5)])
def test_scrimmage_flags_need_binary_values_in_identical_files(opening, tmp_path, flag, bad):
    snap = opening.filter(pl.col("play_type") == "run").head(1)
    frame = snap.with_columns(pl.lit(bad).alias(flag))
    result = _check_same(frame, tmp_path)
    assert result["review_required"]
    assert result["quality"]["after"]["examples"][flag] == snap.select("game_id", "play_id").to_dicts()


def test_success_only_compares_against_finite_epa_when_both_columns_present(opening, tmp_path):
    snaps = opening.filter(pl.col("play_type").is_in(["run", "pass"]))
    assert set(snaps["success"]) == {0.0, 1.0}
    flipped = snaps.with_columns(success=1 - pl.col("success"))
    quality = _check_same(flipped, tmp_path)["quality"]["after"]
    assert quality["issues"] == {"success_epa_disagreement": snaps.height}
    row = snaps.row(0, named=True)
    for epa, expected in ((None, ["missing_success_epa"]), (float("nan"), []), (0, [])):
        assert nfl_rebuild._snap_issues({**row, "success": 0, "epa": epa}) == expected
    del row["epa"]
    assert not nfl_rebuild._snap_issues(row)
    assert not nfl_rebuild._snap_issues({**row, "play_type": None, "shotgun": None})


def test_issue_turnover_cannot_hide_in_equal_totals_or_lost_keys(opening, tmp_path):
    assert opening["play_id"].n_unique() == 5
    left, right = tmp_path / "before.parquet", tmp_path / "after.parquet"

    def variant(drop, keep):
        return opening.filter(pl.col("play_id") != drop).with_columns(
            wp=pl.when(pl.col("play_id") != keep).then(2.0).otherwise(0.5)
        )

    old, new, shared, cleared, broken = opening["play_id"].to_list()
    variant(new, broken).write_parquet(left, metadata=_META)
    variant(old, cleared).reverse().write_parquet(right, metadata=_META)
    report = nfl_rebuild.compare(left, right, _STAMP)
    assert report["quality"]["before"]["issues"]["wp"] == report["quality"]["after"]["issues"]["wp"] == 3
    delta = report["issue_transitions"]
    for state, play in (
        ("play_added", new),
        ("play_removed", old),
        ("persistent", shared),
        ("newly_flagged", broken),
        ("no_longer_flagged", cleared),
    ):
        assert delta["counts"]["wp"][state] == 1
        assert delta["examples"]["wp"][state] == [dict(game_id="2024_01_ARI_BUF", play_id=play)]
    stationary = nfl_rebuild.compare(left, left, _STAMP)
    assert stationary["issue_transitions"]["counts"]["wp"] == {"persistent": 3}


def test_release_clocks_reveal_all_missing_period_values_even_when_identical(tmp_path):
    keys = ["game_id", "play_id", "qtr", "play_type", "half_seconds_remaining", "game_seconds_remaining"]
    frame = pl.read_parquet(_ROOT / "nfl_model_pbp_2024.parquet", columns=keys)
    gaps = frame.filter(pl.col("half_seconds_remaining").is_null() & pl.col("game_seconds_remaining").is_null())
    assert gaps.height == 6
    report = nfl_rebuild._quality(gaps.reverse(), 2024, "after")
    assert report["clock_coverage"] == {"regulation": {"all_missing": 6}}
    assert [(row["game_id"], row["play_id"]) for row in report["missing_clocks"]] == sorted(
        gaps.select("game_id", "play_id").rows()
    )
    assert all(not row["has_play_type"] for row in report["missing_clocks"])


def test_clock_coverage_distinguishes_sources_and_disagreement(overtime):
    kickoff = overtime.filter(play_id=4285)

    def check(frame):
        return nfl_rebuild._quality(frame, 2024, "after")["clock_coverage"]

    assert check(kickoff) == {"overtime": {"corroborated": 1}}
    single = kickoff.drop("game_seconds_remaining")
    assert check(single) == {"overtime": {"single_source": 1}}
    assert check(single.drop("half_seconds_remaining")) == {"overtime": {"no_clock_columns": 1}}
    assert check(single.with_columns(half_seconds_remaining=pl.lit(-1))) == {"overtime": {"invalid": 1}}
    assert check(kickoff.with_columns(half_seconds_remaining=pl.lit(None))) == {"overtime": {"partial": 1}}
    assert check(kickoff.with_columns(half_seconds_remaining=pl.lit(599))) == {"overtime": {"conflict": 1}}
    assert check(kickoff.drop("qtr")) == {"unknown_period": {"unverified": 1}}


def test_missing_clock_windows_do_not_cross_periods_or_infer_times():
    keys = ["game_id", "play_id", "qtr", "play_type", "half_seconds_remaining", "game_seconds_remaining"]
    frame = pl.read_parquet(_ROOT / "nfl_model_pbp_2024.parquet", columns=keys)

    def windows(panel):
        return {
            (r["game_id"], r["play_id"]): r["window"]
            for r in nfl_rebuild._quality(panel, 2024, "after")["missing_clocks"]
        }

    selected = frame.filter(pl.col("game_id").is_in(["2024_05_DAL_PIT", "2024_08_ARI_MIA", "2024_19_WAS_TB"]))
    expected = windows(selected.reverse())
    assert expected == windows(selected)
    for play in (74, 88):
        assert expected["2024_05_DAL_PIT", play] == dict(state="same_clock", rows=2, previous=1, following=102)
    assert expected["2024_08_ARI_MIA", 3341]["state"] == "different_period"
    assert expected["2024_19_WAS_TB", 3854]["state"] == "open_edge"
    assert windows(selected.drop("half_seconds_remaining"))["2024_05_DAL_PIT", 88]["state"] == "unverified_edge"


def test_retained_model_changes_have_context_and_bounded_finite_examples(opening, tmp_path):
    before = opening.with_columns(wp=pl.Series([0.5, 0.5, 0.5, None, 0.5]))
    after = before.with_columns(
        wp=pl.Series([0.75, 0.25, None, 0.2, float("nan")]),
        game_seconds_remaining=pl.when(pl.col("play_id") == before["play_id"][0])
        .then(10)
        .otherwise(pl.col("game_seconds_remaining")),
    ).reverse()
    a, b = tmp_path / "old", tmp_path / "new"
    before.write_parquet(a, metadata=_META)
    after.write_parquet(b, metadata=_META)
    report = nfl_rebuild.compare(a, b, _STAMP)["model_changes"]
    json.dumps(report, allow_nan=False)
    assert report["wp"]["counts"] == dict(higher=1, lower=1, lost=1, filled=1, invalid=1)
    rows = report["wp"]["examples"]
    assert [r["delta"] for r in rows] == [0.25, -0.25]
    assert rows[0]["changed_context"] == ["game_seconds_remaining"] and not rows[1]["changed_context"]
    assert nfl_rebuild.compare(a, a, _STAMP)["model_changes"] == {}
