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


def test_absent_rebuilt_key_is_distinct_from_zero_or_unknown():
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
