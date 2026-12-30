"""Round-trip a real WNBA discrepancy through the weekly writer and offline replay."""

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import box_capture, box_history, box_replay, box_report

ROOT = Path(__file__).parent / "fixtures/weekly_box_examples"
NAME = "WNBA.com"


def _load(tags, folder):
    frames = []
    inputs = []
    for tag, stem in zip(tags, box_history._STEMS[NAME], strict=True):
        path = ROOT / f"{tag}.parquet"
        frames.append(pl.read_parquet(path))
        inputs.append(
            {
                "tag": tag,
                "name": f"{stem}_2026.parquet",
                "rows": frames[-1].height,
                "size": path.stat().st_size,
                "digest": "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        )
    return box_report.SourceBatch(season=2026, newest=2026, frames=frames, inputs=inputs)


def _write(tmp_path, monkeypatch):
    report = tmp_path / "report.json"
    directory = tmp_path / "games"
    monkeypatch.setattr(box_report, "SOURCES", {NAME: box_report.SOURCES[NAME]})
    monkeypatch.setattr(box_report, "_load", _load)
    monkeypatch.setattr(box_report, "_gh", lambda *args: pytest.fail("unexpected network access"))
    assert box_report.main(["--out", str(report), "--capture-dir", str(directory)]) == 0
    return report, directory


@pytest.fixture
def archive(tmp_path, monkeypatch):
    # The released source predates roster corroboration. Exercise both sides of that rule change.
    monkeypatch.setattr(box_report.box_v3_identity, "adjust", lambda plays, player, rebuilt: rebuilt)
    monkeypatch.setattr(box_report, "credit_rules", lambda name: "partial-credits-v1")
    return _write(tmp_path, monkeypatch)


def test_capture_replay_and_current_attribution(tmp_path, monkeypatch, capsys):
    with monkeypatch.context() as previous:
        previous.setattr(box_report.box_v3_identity, "adjust", lambda plays, player, rebuilt: rebuilt)
        previous.setattr(box_report, "credit_rules", lambda name: "partial-credits-v1")
        report, directory = _write(tmp_path, previous)
        args = [str(report), str(directory), "--source", NAME]
        capsys.readouterr()
        assert box_replay.main(args) == 0
        assert json.loads(capsys.readouterr().out)["levels"]["player"]["status"] == "reproduced"
    assert box_replay.main(args) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["original_rules"] != result["current_rules"]
    player = result["levels"]["player"]
    assert player["status"] == "matches_official" and player["official"] == player["current_rebuilt"] == 1
    assert player["original_rebuilt"] == 0


def test_archive_failure_cannot_hide_a_grade(tmp_path, monkeypatch):
    def broken(*args):
        raise OSError("private local path")

    monkeypatch.setattr(box_report.box_v3_identity, "adjust", lambda plays, player, rebuilt: rebuilt)
    monkeypatch.setattr(box_capture, "capture", broken)
    report, _ = _write(tmp_path, monkeypatch)
    source = json.loads(report.read_bytes())["sources"][NAME]
    assert source["capture"] == {"status": "unavailable", "reason": "OSError"}
    assert source["levels"]["player"]["misses"]["ast"] == 1
    assert "private local path" not in report.read_text(encoding="utf8")
    assert "game capture unavailable" in report.with_suffix(".md").read_text(encoding="utf8")


@pytest.mark.parametrize(
    "damage", ["file", "missing", "receipt", "manifest", "path", "example", "typed", "duplicate", "rules", "kind"]
)
def test_invalid_archives_never_claim_a_replay(archive, damage):
    report, directory = archive
    data = json.loads(report.read_bytes())
    source = data["sources"][NAME]
    capture = source["capture"]
    manifest = directory / capture["manifest"]
    path = manifest.parent / "wnba_stats_pbp.parquet"
    if damage == "file":
        path.write_bytes(b"x" + path.read_bytes()[1:])
    elif damage == "missing":
        path.unlink()
    elif damage == "rules":
        source["credit_rules"] = "different"
    elif damage == "kind":
        source["levels"]["player"]["example_kind"] = "missing rebuilt row"
    elif damage == "receipt":
        source["inputs"][0]["size"] += 1
    elif damage == "path":
        capture["manifest"] = "../manifest.json"
    elif damage == "example":
        source["levels"]["player"]["example"]["team_id"] += 1
    elif damage == "typed":
        capture["games"] = [int(capture["games"][0])]
    else:
        raw = manifest.read_bytes()
        if damage == "duplicate":
            raw = b'{"version":1,' + raw.lstrip()[1:]
            capture["sha256"] = hashlib.sha256(raw).hexdigest()
        else:
            raw += b" "
        manifest.write_bytes(raw)
    report.write_text(json.dumps(data), encoding="utf8")
    assert box_replay.main([str(report), str(directory), "--source", NAME]) == 2


@pytest.fixture
def player_game():
    frames = _load(box_report.SOURCES[NAME][0], None).frames
    ours, official, stats = box_report._v3(*frames)["player"]
    example = {
        "stat": "ast",
        "game_id": "1022600001",
        "team_id": 1611661313,
        "player_id": 1629566,
        "official": 1,
        "rebuilt": 0,
    }

    return ours, official, stats, example


def test_absent_rebuilt_key_is_distinct_from_zero_or_unknown(player_game):
    ours, official, stats, example = player_game

    def compare(frame):
        return box_replay._compare((frame, official, stats), "player", example, "missing rebuilt row")

    with pytest.raises(ValueError, match="missing game"):
        compare(ours.clear())
    missing = compare(ours.filter(pl.col("player_id") != 1629566))
    assert missing["status"] == "reproduced" and not missing["present"] and missing["current_rebuilt"] is None
    assert compare(ours.with_columns(ast=pl.lit(0)))["status"] == "changed"
    assert compare(ours.with_columns(ast=pl.lit(None)))["status"] == "unknown"
    with pytest.raises(ValueError, match="ambiguous"):
        compare(pl.concat([ours, ours]))
    with pytest.raises(ValueError, match="official value"):
        box_replay._compare((ours, official, stats), "player", {**example, "official": 2}, "different value")


def test_replay_identifies_player_and_distinguishes_row_and_cell_gaps(player_game):
    ours, official, stats, example = player_game
    damaged = ours.filter(pl.col("player_id") != example["player_id"]).with_columns(
        ast=pl.when(pl.int_range(pl.len()) != 0).then(pl.col("ast"))
    )
    row = box_replay._compare((damaged, official, stats), "player", example, "missing rebuilt row")
    assert row["team_id"] == example["team_id"] and row["player_id"] == example["player_id"]
    coverage = row["game_coverage"]
    assert coverage["official_rows"] == official.height
    assert coverage["rebuilt_rows"] == ours.height - 1
    assert coverage["official_only_rows"] >= 1
    assert coverage["missing_rebuilt_values"] == damaged["ast"].null_count() >= 1
    assert coverage["teams_without_rebuilt_rows"] == []


def test_missing_team_is_not_an_isolated_player_discrepancy(player_game):
    ours, official, stats, example = player_game
    partial = ours.filter(pl.col("team_id") != example["team_id"])
    row = box_replay._compare((partial, official, stats), "player", example, "missing rebuilt row")
    assert row["status"] == "missing_team"
    assert row["game_coverage"]["teams_without_rebuilt_rows"] == [example["team_id"]]


@pytest.mark.parametrize("side", [0, 1])
def test_duplicate_other_player_cannot_pass_replay(player_game, side):
    ours, official, stats, example = player_game
    frames = [ours, official]
    frame = frames[side]
    sibling = frame.filter(pl.col("player_id") != example["player_id"]).head(1)
    frames[side] = pl.concat([frame, sibling])
    with pytest.raises(ValueError, match="ambiguous"):
        box_replay._compare((*frames, stats), "player", example, "different value")


def test_cli_preserves_successful_player_replay_and_failed_team_grade(archive, capsys):
    path, directory = archive
    data = json.loads(path.read_bytes())
    data["sources"][NAME]["levels"]["team"] = {"error": "unavailable"}
    path.write_text(json.dumps(data), encoding="utf8")
    capsys.readouterr()
    assert box_replay.main([str(path), str(directory), "--source", NAME]) == 1
    replay = json.loads(capsys.readouterr().out)
    assert replay["status"] == "incomplete" and replay["incomplete_levels"] == ["team"]
    assert replay["levels"]["player"]["status"] == "reproduced"


def test_cli_marks_rule_changes_even_with_the_same_result(archive, monkeypatch, capsys):
    path, directory = archive
    monkeypatch.setattr(box_report, "credit_rules", lambda name: "changed")
    capsys.readouterr()
    assert box_replay.main([str(path), str(directory), "--source", NAME]) == 1
    replay = json.loads(capsys.readouterr().out)
    assert replay["status"] == "rules_changed"
    assert replay["levels"]["player"]["status"] == "reproduced"


def _zip(entries):
    import io
    import zipfile

    blob = io.BytesIO()
    with zipfile.ZipFile(blob, "w") as output:
        for name, content in entries:
            output.writestr(name, content)
    return blob.getvalue()


def _delivery(archive, damage=None):
    """Wrap the weekly fixture in local Actions responses. Never fetch a live run."""
    from tools.weekly_checks import Audit

    path, directory = archive
    report = json.loads(path.read_bytes())
    rows = [(p.relative_to(directory).as_posix(), p.read_bytes()) for p in sorted(directory.rglob("*")) if p.is_file()]
    if damage == "missing":
        rows.pop()
    elif damage == "extra":
        rows.append(("../unexpected.parquet", rows[-1][1]))
    elif damage == "tampered":
        rows[-1] = (rows[-1][0], b"x" + rows[-1][1][1:])
    elif damage == "duplicate":
        rows.append(rows[-1])
    run = {
        "id": 52392296855,
        "run_attempt": 1,
        "status": "completed",
        "head_branch": "main",
        "event": "schedule",
        "path": ".github/workflows/validation-cron.yml",
        "head_sha": "d21855b6587b3bee2180cfa96fec5e6eaf65331b",
        "created_at": report["date"] + "T00:00:00Z",
        "updated_at": report["date"] + "T23:59:59Z",
    }
    files = []
    bodies = {}
    for name, data in [
        (f"box-report-{run['id']}", _zip([("box_report.json", path.read_bytes())])),
        (f"box-games-{run['id']}-1", _zip(rows)),
    ]:
        number = len(files) + 1
        files.append(
            dict(
                id=number,
                name=name,
                expired=False,
                workflow_run=dict(run),
                digest="sha256:" + hashlib.sha256(data).hexdigest(),
            )
        )
        bodies[f"artifacts/{number}/zip"] = data
    if damage == "digest":
        files[-1]["digest"] = files[0]["digest"]
    elif damage == "owner":
        files[-1]["workflow_run"]["head_sha"] = "other"
    elif damage == "attempt":
        files[-1]["name"] = f"box-games-{run['id']}-2"
    elif damage == "expired":
        files[-1]["expired"] = True
    elif damage == "absent":
        files.pop()
    bodies[f"runs/{run['id']}/artifacts?per_page=100&page=1"] = json.dumps({"artifacts": files}).encode()
    return run, Audit(request=bodies.__getitem__)


def test_history_replays_selected_games_from_verified_delivery(archive, tmp_path, monkeypatch):
    monkeypatch.setattr(box_history, "SOURCES", box_report.SOURCES)
    run, audit = _delivery(archive)
    root = tmp_path / "review"
    result = box_history.collect([run], audit, root)
    entry = result["runs"][0]
    assert entry["games"]["sources"][NAME]["status"] == "reproduced"
    assert result["sources"][NAME]["unverified_game_runs"] == []
    assert result["verified_reports"] == 1 and not result["all_artifacts_verified"]
    assert result["missing_detail_runs"] == [run["id"]]
    receipt = entry["games"]["artifact"]
    assert receipt["revision"] == run["head_sha"] and receipt["attempt"] == 1
    assert (root / receipt["file"]).read_bytes() == audit.read("artifacts/2/zip")
    assert len(list(root.glob("box-*.json"))) == 1
    (root / receipt["file"]).write_bytes(b"conflicting archive")
    again = box_history.collect([run], audit, root)
    assert again["sources"][NAME]["unverified_game_runs"] == [run["id"]]
    assert (root / receipt["file"]).read_bytes() == b"conflicting archive"


@pytest.mark.parametrize("damage", ["digest", "owner", "expired", "attempt", "missing", "extra", "tampered", "absent"])
def test_history_bad_games_preserves_aggregate(archive, tmp_path, monkeypatch, damage):
    monkeypatch.setattr(box_history, "SOURCES", box_report.SOURCES)
    run, audit = _delivery(archive, damage)
    result = box_history.collect([run], audit, tmp_path / "reviews")
    assert result["verified_reports"] == 1
    assert result["runs"][0]["games"]["sources"][NAME]["status"] == "unverified"
    assert result["sources"][NAME]["unverified_game_runs"] == [run["id"]]
    assert not result["sources"][NAME]["review_eligible"]


def test_history_rejects_duplicate_members(archive, tmp_path, monkeypatch):
    monkeypatch.setattr(box_history, "SOURCES", box_report.SOURCES)
    with pytest.warns(UserWarning, match="Duplicate name"):
        run, audit = _delivery(archive, "duplicate")
    results = box_history.collect([run], audit, tmp_path / "reviews")
    assert "repeated" in results["runs"][0]["games"]["error"]


def test_history_distinguishes_rule_changes_and_corrections(archive, tmp_path, monkeypatch):
    monkeypatch.setattr(box_history, "SOURCES", box_report.SOURCES)
    run, audit = _delivery(archive)
    root = tmp_path / "reviews"
    monkeypatch.setattr(box_report, "credit_rules", lambda name: "changed")
    results = box_history.collect([run], audit, root)
    assert results["runs"][0]["games"]["sources"][NAME]["status"] == "rules_changed"
    assert results["sources"][NAME]["unverified_game_runs"] == [run["id"]]


def test_history_changed_player_credit_is_visible(tmp_path, monkeypatch):
    monkeypatch.setattr(box_report, "SOURCES", {NAME: box_report.SOURCES[NAME]})
    monkeypatch.setattr(box_history, "SOURCES", box_report.SOURCES)
    with monkeypatch.context() as previous:
        previous.setattr(box_report.box_v3_identity, "adjust", lambda plays, player, rebuilt: rebuilt)
        previous.setattr(box_report, "credit_rules", lambda name: "partial-credits-v1")
        archive = _write(tmp_path, previous)
    run, audit = _delivery(archive)
    results = box_history.collect([run], audit, tmp_path / "reviews")
    source = results["runs"][0]["games"]["sources"][NAME]
    assert source["status"] == "changed"
    assert source["levels"]["player"]["status"] == "matches_official"


def test_history_clean_source_needs_no_archive(tmp_path, monkeypatch):
    monkeypatch.setattr(box_history, "SOURCES", {NAME: box_report.SOURCES[NAME]})
    report, _ = _write(tmp_path, monkeypatch)
    data = json.loads(report.read_bytes())
    source = data["sources"][NAME]
    assert source["capture"] == {"status": "no_examples"}

    def status():
        return box_history._game_evidence({}, None, [], tmp_path, data)["sources"][NAME]["status"]

    assert status() == "no_examples"
    source["credit_rules"] = "stale"
    assert status() == "rules_changed"
    source.pop("capture")
    assert status() == "legacy"
    source["capture"] = {"status": "unavailable"}
    assert status() == "unavailable"


def test_history_grade_error_cannot_be_repaired_by_another_levels_replay(archive, tmp_path, monkeypatch):
    monkeypatch.setattr(box_history, "SOURCES", box_report.SOURCES)
    path, _ = archive
    data = json.loads(path.read_bytes())
    data["sources"][NAME]["levels"]["team"] = {"error": "unavailable"}
    path.write_text(json.dumps(data), encoding="utf8")
    run, audit = _delivery(archive)
    result = box_history.collect([run], audit, tmp_path / "review")
    assert result["runs"][0]["games"]["sources"][NAME]["status"] == "incomplete"


def test_four_week_gate_requires_every_game_replay(archive, tmp_path, monkeypatch):
    """Vary only delivery evidence over four copies of the same real observations."""
    from datetime import date, timedelta

    monkeypatch.setattr(box_history, "SOURCES", box_report.SOURCES)
    # Use the captured full-week denominators, since one game may have all-zero stats.
    data = json.loads((Path(__file__).parents[1] / "fixtures/ci/box-2026-12-24.json").read_bytes())
    data["sources"] = {NAME: data["sources"][NAME]}
    run, audit = _delivery(archive)
    days = [date.fromisoformat(data["date"]) - timedelta(weeks=i) for i in range(4)]
    runs = [
        dict(run, id=run["id"] - i, conclusion="success", created_at=f"{day}T00:00:00Z", updated_at=f"{day}T23:59:59Z")
        for i, day in enumerate(days)
    ]
    status = "reproduced"

    def observed(current, audit, directory, ledger):
        i = run["id"] - current["id"]
        ledger[NAME] = set()
        return (
            days[i],
            json.dumps({**data, "date": days[i].isoformat()}).encode(),
            {
                "archive_digest": "local test",
                "artifact_id": i + 1,
                "details": {},
                "report_complete": True,
                "source_errors": {},
                "input_errors": {},
                "games": {"sources": {NAME: {"status": status if i == 1 else "reproduced"}}},
            },
        )

    monkeypatch.setattr(box_history, "_report", observed)
    result = box_history.collect(runs, audit, tmp_path / "review")
    assert result["sources"][NAME]["review_eligible"]
    assert result["all_artifacts_verified"]
    for conclusion in (None, "failure", "cancelled"):
        damaged = [*runs]
        damaged[1] = dict(runs[1], conclusion=conclusion)
        if conclusion is None:
            damaged[1].pop("conclusion")
        result = box_history.collect(damaged, audit, tmp_path / "review")
        assert not result["sources"][NAME]["review_eligible"]
        assert result["ineligible_runs"] == [runs[1]["id"]]
        assert result["verified_reports"] == 4
    for status in ("unavailable", "unverified", "legacy", "changed", "rules_changed", "incomplete"):
        result = box_history.collect(runs, audit, tmp_path / "review")
        assert not result["sources"][NAME]["review_eligible"]
        assert result["sources"][NAME]["unverified_game_runs"] == [runs[1]["id"]]
        assert not result["all_artifacts_verified"]
