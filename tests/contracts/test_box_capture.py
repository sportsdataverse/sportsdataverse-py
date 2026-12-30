"""Capture tests use actual release extracts, with filenames specific to these slices."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.validation import box_capture, box_history, box_report

FIX = Path(__file__).parent / "fixtures" / "weekly_box_examples"
BASEBALL = "NCAA baseball"
WNBA = "WNBA.com"


def _case(name: str) -> tuple[list[pl.DataFrame], dict]:
    tags, _ = box_report.SOURCES[name]
    frames, inputs = [], []
    for tag, stem in zip(tags, box_history._STEMS[name], strict=True):
        path = FIX / f"{tag}.parquet"
        frame = pl.read_parquet(path)
        frames.append(frame)
        inputs.append(
            {
                "tag": tag,
                "name": f"{stem}_2026.parquet",
                "rows": frame.height,
                "size": path.stat().st_size,
                "digest": "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        )
    if name == BASEBALL:
        # The December 28 report's two examples, from different games.
        levels: dict = {
            "team": {"example": dict(game_id="6483552", team_id="Troy", stat="ab", official=29, rebuilt=30)},
            "player": {
                "example": dict(
                    game_id="6437824",
                    team_id="Sacramento St.",
                    player_id="pimentelguerrero",
                    stat="ab",
                    official=3,
                    rebuilt=0,
                )
            },
        }
    else:
        levels = {
            "player": {
                "example": dict(
                    game_id="1022600001", team_id=1611661313, player_id=1629566, stat="ast", official=1, rebuilt=0
                )
            }
        }
    for entry in levels.values():
        entry["example_kind"] = (
            "missing rebuilt row" if "player_id" in entry["example"] and name == BASEBALL else "different value"
        )
    return frames, {
        "inputs": inputs,
        "season": 2026,
        "newest": 2026,
        "credit_rules": "partial-credits-v1",
        "levels": levels,
    }


@pytest.mark.parametrize(("name", "games"), [(WNBA, ["1022600001"]), (BASEBALL, ["6483552", "6437824"])])
def test_capture_preserves_examples_receipts_and_rows(tmp_path: Path, name: str, games: list[str]) -> None:
    frames, source = _case(name)
    summary = box_capture.capture(tmp_path, name, frames, source)
    assert summary["status"] == "captured" and summary["games"] == games
    path = tmp_path / summary["manifest"]
    assert summary["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    manifest = json.loads(path.read_bytes())
    assert manifest["inputs"] == source["inputs"]
    assert manifest["games"] == games
    assert manifest["source"] == name and manifest["season"] == 2026
    assert manifest["examples"] == {k: v["example"] for k, v in source["levels"].items() if v.get("example")}
    for item, frame, receipt in zip(manifest["files"], frames, source["inputs"], strict=True):
        data = path.parent / item["path"]
        assert item["tag"] == receipt["tag"]
        assert item["path"] == f"{receipt['tag']}.parquet"
        assert item["sha256"] == hashlib.sha256(data.read_bytes()).hexdigest()
        assert item["bytes"] == data.stat().st_size
        assert item["rows"] == frame.height
        assert_frame_equal(pl.read_parquet(data), frame)


def test_capture_tags_preserve_order_without_aliasing_the_registry() -> None:
    _, source = _case(BASEBALL)
    inputs = source["inputs"]
    tags = box_capture.validate_inputs(BASEBALL, source["season"], inputs)
    assert tags == [item["tag"] for item in inputs]
    assert tags is not box_report.SOURCES[BASEBALL][0]
    for invalid in (inputs[:-1], inputs[::-1], [inputs[0], inputs[0], *inputs[2:]]):
        with pytest.raises(ValueError):
            box_capture.validate_inputs(BASEBALL, source["season"], invalid)


@pytest.mark.parametrize("missing", [True, False])
def test_capture_tag_must_be_a_string(missing: bool) -> None:
    _, source = _case(WNBA)
    receipt = source["inputs"][0]
    if missing:
        receipt.pop("tag")
    else:
        receipt["tag"] = receipt["rows"]
    with pytest.raises(ValueError, match="Invalid capture receipt"):
        box_capture.validate_inputs(WNBA, source["season"], source["inputs"])


def test_only_example_games_and_no_overwrite(tmp_path: Path) -> None:
    frames, source = _case(BASEBALL)
    source["levels"]["player"]["example"] = None
    summary = box_capture.capture(tmp_path, BASEBALL, frames, source)
    directory = tmp_path / source["inputs"][0]["tag"]
    original = (directory / "manifest.json").read_bytes()
    assert summary["games"] == ["6483552"]
    for frame, receipt in zip(frames, source["inputs"], strict=True):
        data = pl.read_parquet(directory / f"{receipt['tag']}.parquet")
        assert_frame_equal(data, frame.filter(contest_id="6483552"))
    with pytest.raises(FileExistsError):
        box_capture.capture(tmp_path, BASEBALL, frames, source)
    assert (directory / "manifest.json").read_bytes() == original


def test_missing_official_game_cleans_up_already_staged_plays(tmp_path: Path) -> None:
    frames, source = _case(BASEBALL)
    frames[1] = frames[1].with_columns(contest_id=pl.lit("6483552"))
    with pytest.raises(ValueError, match="Missing capture game"):
        box_capture.capture(tmp_path, BASEBALL, frames, source)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("field", ["tag", "name", "rows", "digest"])
def test_invalid_receipt_rejected_before_writing(tmp_path: Path, field: str) -> None:
    frames, source = _case(BASEBALL)
    source["inputs"][0][field] = 1 if field == "rows" else "../outside"
    with pytest.raises(ValueError, match="receipt"):
        box_capture.capture(tmp_path, BASEBALL, frames, source)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("limit", ["MAX_FILE_BYTES", "MAX_MANIFEST_BYTES", "MAX_ROWS"])
def test_excessive_capture_is_never_published(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, limit: str) -> None:
    frames, source = _case(BASEBALL)
    monkeypatch.setattr(box_capture, limit, 1)
    with pytest.raises(ValueError, match="limit exceeded"):
        box_capture.capture(tmp_path, BASEBALL, frames, source)
    assert not list(tmp_path.iterdir())


def test_game_identity_is_not_coerced_and_no_examples_write_nothing(tmp_path: Path) -> None:
    frames, source = _case(BASEBALL)
    source["levels"]["player"] = {}
    source["levels"]["team"]["example"]["game_id"] = 6483552
    with pytest.raises(ValueError, match="game key type"):
        box_capture.capture(tmp_path, BASEBALL, frames, source)
    source["levels"]["team"] = {"example": None}
    assert box_capture.capture(tmp_path, BASEBALL, frames, source) == {"status": "no_examples"}
    assert not list(tmp_path.iterdir())
