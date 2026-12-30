"""Real six-feed replay from 2026-12-24. No release floor is inferred from a partial window."""

from pathlib import Path

import pytest

from tools.validation.box_history import collect
from tools.validation.box_report import trend
from tools.weekly_checks import Audit


def test_local_replay_keeps_denominators_and_exclusions():
    path = Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json"
    report = trend([path])
    assert len(report) == 6
    assert all(r["comparable_weeks"] == 1 and not r["review_eligible"] for r in report.values())
    players = report["NCAA baseball"]["reports"][0]["levels"]["player"]
    assert players["example_kind"] == "missing rebuilt row"
    assert players["games"] == 8515
    assert players["ours_only"] == 28732
    assert players["stats"]["sb"]["nonzero_n"] > 0
    assert report["NBA.com"]["reports"][0]["levels"]["team"]["games_without_plays"] == 1
    assert report["ESPN NFL players"]["reports"][0]["levels"]["player"]["games"] == 273


def test_missing_week_cannot_reuse_local_reports(tmp_path: Path):
    run = {
        "id": 50892489224,
        "created_at": "2026-12-21T20:31:33Z",
        "status": "completed",
        "run_attempt": 1,
        "path": ".github/workflows/validation-cron.yml",
        "head_sha": "f1e43b2fce927b68f0dbc5130d78bf8d5abe3533",
        "head_branch": "main",
        "event": "schedule",
    }
    path = Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json"
    (tmp_path / path.name).write_bytes(path.read_bytes())
    audit = Audit(request=lambda _: b'{"artifacts":[{"name":"validation-findings-50892489224"}]}')
    result = collect([run], audit, tmp_path)
    entry = result["runs"][0]
    assert entry["unverified"] == "missing box-report-50892489224"
    assert entry["run_issues"] == ["run_not_successful", "invalid_updated_at"]
    assert result["ineligible_runs"] == [run["id"]]
    assert entry["attempt"] == 1 and entry["workflow"] == run["path"]
    assert entry["expected_report"] == "box-report-50892489224"
    assert entry["expected_details"] == "box-audit-50892489224-1"
    assert all(not row["reports"] and not row["review_eligible"] for row in result["sources"].values())

    assert not result["missing_detail_runs"]  # No aggregate to audit.
    assert result["unverified_runs"] == [50892489224]
    assert result["verified_reports"] == 0 and not result["all_artifacts_verified"]
    assert all(row["weeks_short"] == 4 for row in result["sources"].values())

    invalid = [run, run, dict(run, run_attempt=True), dict(run, run_attempt=2)]
    repeated = collect(invalid, audit, tmp_path)
    assert [row["unverified"] for row in repeated["runs"]] == [
        "missing box-report-50892489224",
        "duplicate scheduled run",
        "invalid run identity, attempt or creation time",
        "duplicate scheduled run",
    ]
    assert not repeated["all_artifacts_verified"]


@pytest.mark.parametrize("bad", [b'{"inputs":{"size":4,"size":5}}', b'{"rate":NaN}', b'{"rate":1e999}', b"[]"])
def test_ambiguous_weekly_json_is_unverified(bad):
    from tools.validation.box_history import _evidence_json

    with pytest.raises(ValueError):
        _evidence_json(bad)


def test_missing_levels_and_impossible_rates_do_not_reach_trend():
    from tools.validation.box_history import _check_sources, _evidence_json

    path = Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json"
    sources = _evidence_json(path.read_bytes())["sources"]
    _check_sources(sources)
    name = "ESPN NFL players"
    player = sources[name]["levels"]["player"]
    stat = "completions"
    metric = player["stats"][stat]
    for levels in (None, {}, {"player": []}, {"team": player}):
        with pytest.raises(ValueError, match="levels|grade"):
            _check_sources({name: {"levels": levels}})
    for change in (
        {"games": True},
        {"games_without_plays": -1},
        {"stats": []},
        {"stats": dict(player["stats"], completions=None)},
        {"stats": dict(player["stats"], completions=dict(metric, nonzero_n=metric["n"] + 1))},
        {"stats": dict(player["stats"], completions=dict(metric, nonzero_exact_pct=100))},
        {"misses": {stat: True}},
        {"misses": {stat: metric["nonzero_n"] + 1}},
        {"misses": dict(player["misses"], unknown=1)},
        {"misses": {}},
        {"exact_pct": 100},
        {"nonzero_exact_pct": False},
    ):
        with pytest.raises(ValueError, match="ESPN NFL players"):
            _check_sources({name: {"levels": {"player": player | change}}})


def test_weekly_outcomes_must_distinguish_errors_from_grades():
    from tools.validation.box_history import _check_sources, _evidence_json

    path = Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json"
    name = "ESPN NFL players"
    source = _evidence_json(path.read_bytes())["sources"][name]
    _check_sources({name: {"error": "not reached before the run stopped"}})
    _check_sources({name: {"levels": {"player": {"error": "no game is on both sides"}}}})
    for error in (False, "  ", ["failed"], "no box"):
        with pytest.raises(ValueError, match="ambiguous source"):
            _check_sources({name: dict(source, error=error)})
        with pytest.raises(ValueError, match="ambiguous grade"):
            _check_sources({name: {"levels": {"player": {"error": error, "misses": {}}}}})


def test_weekly_examples_and_absences_match_the_graded_statistics():
    from tools.validation.box_history import _check_grade, _evidence_json

    path = Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json"
    sources = _evidence_json(path.read_bytes())["sources"]
    grade = sources["NBA.com"]["levels"]["team"]
    example = grade["example"]
    assert example["stat"] == "ast" and grade["misses"]["ast"] == grade["misses"]["points"]
    for absent in (None, "ast", ["ast"], [None], [" "], ["new", "new"]):
        with pytest.raises(ValueError, match="unreported"):
            _check_grade("NBA.com-team", dict(grade, stats_without_numbers=absent))
    for changed in (
        None,
        dict(example, stat="points"),
        dict(example, official=example["rebuilt"]),
        dict(example, rebuilt=False),
    ):
        with pytest.raises(ValueError, match="example"):
            _check_grade("NBA.com-team", dict(grade, example=changed))
    zero = sources["WNBA.com"]["levels"]["team"]
    with pytest.raises(ValueError, match="example without misses"):
        _check_grade("WNBA.com-team", dict(zero, example=example))
    with pytest.raises(ValueError, match="empty missed statistic"):
        _check_grade("WNBA.com-team", dict(zero, misses={"points": 0}))
    missing = sources["NCAA baseball"]["levels"]["player"]
    with pytest.raises(ValueError, match="example values"):
        _check_grade("NCAA baseball-player", dict(missing, example=dict(missing["example"], rebuilt=1)))


def test_an_empty_listing_cannot_make_a_complete_window(tmp_path):
    result = collect([], Audit(), tmp_path)
    assert not result["all_inputs_documented"]
    assert not result["all_artifacts_verified"]
    assert result["verified_reports"] == 0
    assert result["unverified_runs"] == []
    assert all(row["weeks_short"] == 4 for row in result["sources"].values())


def test_weekly_counts_require_consistent_game_and_stat_denominators():
    import json
    from tools.validation.box_report import _comparable_counts

    data = json.loads((Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json").read_bytes())
    levels = data["sources"]["NCAA baseball"]["levels"]
    assert _comparable_counts(levels)
    assert not _comparable_counts(dict(levels, team=dict(levels["team"], games=levels["team"]["games"] - 1)))
    sb = levels["player"]["stats"]["sb"]
    for count in (None, 0, -1, True, sb["n"] + 1):
        sb["nonzero_n"] = count
        assert not _comparable_counts(levels)


def test_retained_report_and_provenance_are_immutable(tmp_path):
    from tools.validation.box_history import _retain

    fixture = Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json"
    content = fixture.read_bytes()
    target = tmp_path / fixture.name
    _retain(target, content)
    _retain(target, content)
    with pytest.raises(ValueError, match="local copy differs"):
        _retain(target, content[:-1])
    assert target.read_bytes() == content


def test_detail_archive_must_match_the_observed_rows(tmp_path: Path) -> None:
    import io
    import json
    import zipfile

    import polars as pl

    from tools.validation.box_audit import review
    from tools.validation.box_history import SOURCES, _check_rows

    data = pl.read_parquet(Path(__file__).parent / "fixtures/bball_box_parity/nba_team_box.parquet")
    review(tmp_path, "ESPN nba", "team", data.slice(1), data, ["team_score"])
    sources = {name: {} for name in SOURCES}
    sources["ESPN nba"] = {"levels": {"team": {}}}

    def archive():
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            for path in tmp_path.iterdir():
                z.write(path, path.name)
        return buf.getvalue()

    summary = tmp_path / "ESPN nba-team.json"
    counts = json.loads(summary.read_bytes())
    assert counts["counts"] == {"missing_rebuilt_row": 1}
    from tools.validation.box_history import _recurring

    ledger = {}
    assert _check_rows(archive(), sources, ledger)["ESPN nba-team"] == counts["counts"]
    for grade in (
        {"games": 1, "games_without_plays": data.height},
        {"games": 1, "official_only_rows": data.height, "rebuilt_only_rows": 0, "missing_rebuilt_values": 0},
        {"games": 1, "official_only_rows": 0, "rebuilt_only_rows": data.height - 1, "missing_rebuilt_values": 0},
        {"games": 1, "games_without_box": data.height},
        {"games": 1, "repeated_rows": data.height},
        {"games": 1, "stats": {"team_score": {"n": data.height + 1}}},
    ):
        with pytest.raises(ValueError, match="detail rows cannot cover reported games"):
            _check_rows(archive(), {"ESPN nba": {"levels": {"team": grade}}})
    (key,) = ledger["ESPN nba"]
    assert key[0] == "team" and "missing_rebuilt_row" in key
    # Legacy weekly summaries predate per-table hashes. Only the historical
    # collector may accept them under the enclosing verified Actions digest.
    from tools.validation.box_audit_summary import summarize

    legacy = {k: v for k, v in counts.items() if k != "sha256"}
    summary.write_text(json.dumps(legacy))
    assert _check_rows(archive(), sources, legacy=True)["ESPN nba-team"] == counts["counts"]
    with pytest.raises(ValueError, match="digest mismatch"):
        _check_rows(archive(), sources)
    assert "| ESPN nba | team | | | Not validated |" in summarize(tmp_path)
    summary.write_text(json.dumps(dict(counts, sha256="0" * 64)))
    with pytest.raises(ValueError, match="digest mismatch"):
        _check_rows(archive(), sources, legacy=True)
    summary.write_text(json.dumps(counts))
    assert not _recurring([[key, key]])
    assert _recurring([[key, key], [key]]) == [{"key": key, "weeks": 2}]
    summary.write_text(json.dumps(dict(counts, counts={})))
    with pytest.raises(ValueError, match="counts differ"):
        _check_rows(archive(), sources)
    summary.write_text(json.dumps(counts))
    parquet = tmp_path / "ESPN nba-team.parquet"
    # A valid digest does not tie a discrepancy table to the correct set of stats.
    import hashlib

    original = pl.read_parquet(parquet)
    original.with_columns(stat=pl.lit("other")).write_parquet(parquet)
    summary.write_text(json.dumps(dict(counts, sha256=hashlib.sha256(parquet.read_bytes()).hexdigest())))
    grade = {"stats": {"team_score": {"n": 1}}}
    with pytest.raises(ValueError, match="unknown detail statistic"):
        _check_rows(archive(), {"ESPN nba": {"levels": {"team": grade}}})
    partial = original.drop("game_id")
    partial.write_parquet(parquet)
    with pytest.raises(pl.exceptions.ColumnNotFoundError):
        _check_rows(archive(), sources)


def test_current_archive_requires_all_eight_espn_basketball_samples(tmp_path):
    import io
    import zipfile

    import polars as pl

    from tools.validation.box_audit import review
    from tools.validation.box_history import _check_rows, _detail_sources

    capture = Path(__file__).parent / "fixtures/bball_box_parity"
    report = {"sources": {}}
    assert not _detail_sources(report)
    sources = _detail_sources(dict(report, detail_format="sha256"))
    assert not report["sources"]  # No synthetic aggregate grade for these samples.
    for league in ("nba", "wnba", "mbb", "wbb"):
        for level in ("team", "player"):
            frame = pl.read_parquet(capture / f"{league}_{level}_box.parquet")
            if level == "player":
                frame = frame.with_columns(player_id=pl.col("athlete_id").cast(pl.Int64))
            review(tmp_path, f"ESPN {league}", level, frame.slice(1), frame, ["team_score"])

    def archive():
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as bundle:
            for path in tmp_path.iterdir():
                bundle.write(path, path.name)
        return buf.getvalue()

    assert len(_check_rows(archive(), sources)) == 8
    for extra in ("ESPN wbb-coach.json", "other-team.parquet", "sub/ESPN nba-player.json", "sub\\sample"):
        raw = io.BytesIO(archive())
        with zipfile.ZipFile(raw, "a") as altered:
            altered.writestr(extra, b"")
        with pytest.raises(ValueError, match="member"):
            _check_rows(raw.getvalue(), sources)
    with pytest.raises(ValueError, match="unexpected discrepancy level"):
        _check_rows(archive(), {**sources, "ESPN wbb": {"levels": {"coach": {}}}})
    ledger = {"older": {("retained",)}}
    (tmp_path / "ESPN wbb-player.json").write_text("{}")
    with pytest.raises(ValueError, match="missing counts"):
        _check_rows(archive(), sources, ledger)
    assert ledger == {"older": {("retained",)}}
    (tmp_path / "ESPN wbb-player.parquet").unlink()
    with pytest.raises(KeyError, match="ESPN wbb-player"):
        _check_rows(archive(), sources)


def test_optional_archive_io_failure_keeps_aggregate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fault-inject the two optional writes during a replay, without claiming a scheduled artifact."""
    import io
    import zipfile
    from tools.validation import box_history

    capture = (Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json").read_bytes()
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as bundle:
        bundle.writestr("box_report.json", capture)
    run = dict(
        id=50892489224,
        run_attempt=1,
        status="completed",
        head_branch="main",
        event="schedule",
        path=".github/workflows/validation-cron.yml",
        head_sha="f1e43b2fce927b68f0dbc5130d78bf8d5abe3533",
        created_at="2026-12-24T00:00:00Z",
        updated_at="2026-12-24T23:59:59Z",
    )
    monkeypatch.setattr(box_history, "pages", lambda *args: [])
    monkeypatch.setattr(
        box_history,
        "artifact",
        lambda *args: (archive.getvalue(), {"artifact_id": 0, "archive_digest": "local replay"}),
    )

    def replay_details(raw, sources, ledger, *, legacy):
        assert legacy
        return {}

    monkeypatch.setattr(box_history, "_check_rows", replay_details)
    retain = box_history._retain
    for suffix in (".zip", ".json"):

        def fail_optional(path, content, failed=suffix):
            if path.name.startswith(("box-audit-", "details-")) and path.suffix == failed:
                raise OSError("detail write failed")
            retain(path, content)

        monkeypatch.setattr(box_history, "_retain", fail_optional)
        result = collect([run], Audit(), tmp_path)
        assert not result["all_inputs_documented"]
        assert result["runs"][0]["input_errors"]
        assert result["sources"]["NBA.com"]["invalid_input_runs"] == [run["id"]]
        assert result["verified_reports"] == 1 and result["verified_details"] == 0
        assert result["missing_detail_runs"] == [result["runs"][0]["run"]]
        assert result["runs"][0]["details_unverified"] == "detail write failed"
        assert (tmp_path / result["runs"][0]["report"]).read_bytes() == capture
        assert not any(r["review_eligible"] for r in result["sources"].values())

    # A damaged aggregate must not crash collection or erase the retained week.
    import json

    partial = json.loads(capture)
    partial["sources"]["NBA.com"]["levels"] = None
    broken = io.BytesIO()
    with zipfile.ZipFile(broken, "w") as bundle:
        bundle.writestr("box_report.json", json.dumps(partial))
    monkeypatch.setattr(box_history, "artifact", lambda *args: (broken.getvalue(), {}))
    failed = collect([run], Audit(), tmp_path)
    assert "invalid levels" in failed["runs"][0]["unverified"]
    assert not failed["verified_reports"]
    assert (tmp_path / result["runs"][0]["report"]).read_bytes() == capture


def test_release_receipts_require_each_tag_once_and_current():
    import json
    from tools.validation.box_history import SOURCES, _input_problem

    captured = json.loads((Path(__file__).parents[1] / "fixtures/ci/box-inputs-2026-12-27.json").read_bytes())
    assert captured.keys() == SOURCES.keys()
    for name, source in captured.items():
        inputs = source["inputs"]
        assert _input_problem(name, source) is None
        assert _input_problem(name, dict(source, inputs=inputs[::-1])) is None
        assert _input_problem(name, dict(source, newest=source["season"] + 1)) == "missing or stale season"
        assert _input_problem(name, dict(source, inputs=None)) == "missing receipts"
        assert "duplicate" in _input_problem(name, dict(source, inputs=[*inputs, inputs[0]]))
        assert inputs[-1]["tag"] in _input_problem(name, dict(source, inputs=inputs[:-1]))
        assert _input_problem(name, dict(source, inputs=[None])) == "unexpected receipt"
        relabelled = [inputs[0], dict(inputs[0], tag=inputs[1]["tag"]), *inputs[2:]]
        assert "filename" in _input_problem(name, dict(source, inputs=relabelled))
        for change in (
            {"digest": inputs[1]["digest"]},
            {"name": inputs[1]["name"]},
            {"size": True},
            {"size": 0},
            {"digest": inputs[0]["digest"][:-1]},
            {"name": "../" + inputs[0]["name"]},
            {"name": inputs[0]["name"].replace(str(source["season"]), "1999")},
            {"rows": False},
            {"rows": 0},
            {"tag": []},
        ):
            damaged = [inputs[0] | change, *inputs[1:]]
            assert _input_problem(name, dict(source, inputs=damaged))


def test_weekly_receipts_must_cover_games_on_the_correct_side():
    from tools.validation.box_history import _evidence_json, _input_problem

    root = Path(__file__).parents[1] / "fixtures/ci"
    name = "NBA.com"
    source = _evidence_json((root / "box-inputs-2026-12-27.json").read_bytes())[name]
    # Use the earlier capture to exercise lower bounds only, not to certify a release.
    team = _evidence_json((root / "box-2026-12-24.json").read_bytes())["sources"][name]["levels"]["team"]
    assert team["games_without_plays"] == 1 and team["games_without_box"] == 0
    source["levels"] = {"team": team}
    plays, box, _ = source["inputs"]
    plays["rows"] = box["rows"] = team["games"]
    assert _input_problem(name, source) == "too few official rows for team games"
    box["rows"] += 1
    assert _input_problem(name, source) is None
    team["games_without_box"] += 1
    assert _input_problem(name, source) == "too few play rows for team games"


def test_examples_preserve_complete_keys_at_the_correct_level():
    from tools.validation.box_history import _check_grade, _evidence_json

    path = Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json"
    levels = _evidence_json(path.read_bytes())["sources"]["NBA.com"]["levels"]
    for level, row in levels.items():
        example = row["example"]
        assert example["game_id"].startswith("00")
        for damage in ({"game_id": False}, {"team_id": "  "}, {"player_id": None}, {"game_id": 1.5}):
            with pytest.raises(ValueError, match="example identity"):
                _check_grade("NBA.com-" + level, dict(row, example=example | damage))


@pytest.fixture
def weekly_boxes():
    import json
    import polars as pl

    path = Path(__file__).parent / "fixtures/nfl_box_audit.json"
    player = pl.DataFrame(json.loads(path.read_bytes())["rebuilt"])
    # Each captured player belongs to a distinct team and game. Exercise cohort
    # bookkeeping only, without treating a player's credits as official team totals.
    return player.drop("player_id"), player


def test_sparse_coverage_needs_missing_or_unmatched_credits(weekly_boxes):
    import polars as pl
    from tools.validation.box_report import grade
    from tools.validation.box_history import _check_grade

    _, player = weekly_boxes
    row = grade({"player": (player, player, ["rush_tds"])})["player"]
    _check_grade("player", row)
    for damage in ({"unobserved_zero_matches": 1}, {"missing_rebuilt_values": 1}):
        with pytest.raises(ValueError, match="sparse coverage"):
            _check_grade("player", row | damage)

    shifted = player.with_columns(player_id=pl.col("player_id").reverse())
    missing = grade({"player": (shifted, player, ["rush_yards"])})["player"]
    _check_grade("player", missing)
    with pytest.raises(ValueError, match="sparse coverage"):
        _check_grade("player", dict(missing, official_only_rows=0))


def test_weekly_opposite_game_lists_must_describe_one_intersection(weekly_boxes):
    from tools.validation.box_history import _check_cohorts
    from tools.validation.box_report import grade

    team, player = weekly_boxes
    levels = grade({"team": (team.head(1), team, ["rush_yards"]), "player": (player.tail(1), player, ["rush_yards"])})
    _check_cohorts("capture", levels)
    team_only = levels["team"]["games_only_at_level"]
    missing = dict(levels["player"])
    del missing["games_only_at_level"]
    for bad in (
        missing,
        dict(levels["player"], games_only_at_level=team_only),
        dict(levels["player"], games_only_at_level=[]),
    ):
        with pytest.raises(ValueError, match="game cohort"):
            _check_cohorts("capture", dict(levels, player=bad))


def test_failed_grades_cannot_claim_partial_results_or_invalid_counts(weekly_boxes):
    from tools.validation.box_history import _check_sources
    from tools.validation.box_report import grade

    _, player = weekly_boxes
    levels = grade({"player": (player.head(1), player.tail(1), ["rush_yards"])})
    assert "error" in levels["player"]
    _check_sources({"ESPN NFL players": {"levels": levels}})
    for damage in (
        {"games": False},
        {"ours_only": -1},
        {"stats_without_numbers": []},
        {"example_kind": "different value"},
    ):
        with pytest.raises(ValueError, match="grade"):
            _check_sources({"ESPN NFL players": {"levels": {"player": levels["player"] | damage}}})


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        ({"head_sha": "f1e43b2"}, "invalid_revision"),
        ({"conclusion": "failure"}, "run_not_successful"),
        ({"created_at": "2026-12-21"}, "invalid_created_at"),
        ({"updated_at": "2026-12-21T20:31:33"}, "invalid_updated_at"),
        ({"updated_at": "2026-12-21T20:31:32Z"}, "reversed_run_times"),
    ],
)
def test_history_identifies_unusable_attempt_metadata(change, problem):
    from tools.validation.box_history import _run_issues

    run = dict(
        head_sha="f1e43b2fce927b68f0dbc5130d78bf8d5abe3533",
        created_at="2026-12-21T20:31:33Z",
        updated_at="2026-12-21T20:31:33+00:00",
        conclusion="success",
    )
    assert not _run_issues(run)
    assert _run_issues({**run, **change}) == [problem]
