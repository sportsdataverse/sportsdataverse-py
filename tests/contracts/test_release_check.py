"""Exercise the local release gate with captured ESPN rows and damaged copies."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.release_check import main

FIX = Path(__file__).parent / "fixtures/bball_box_parity"


@pytest.fixture
def bundle(tmp_path):
    data = pl.read_parquet(FIX / "mbb_team_box.parquet").select("game_id", "team_id", "team_score")
    args = ["--dataset", "mbb-2026", "--producer", "a" * 40, "--library", "b" * 40, "--stats", "team_score"]
    for name in ["baseline", "candidate", "readback", "official", "finals"]:
        path = tmp_path / name
        (data.select("game_id").unique() if name == "finals" else data).write_parquet(path)
        args.extend([f"--{name}", str(path)])
    return data, args + ["--out", str(tmp_path / "out")]


def test_readback_and_stale_manifest(bundle, tmp_path):
    data, args = bundle
    data.slice(1).write_parquet(tmp_path / "baseline")
    assert main(args) == 0
    path = tmp_path / "out/manifest.json"
    saved = path.read_bytes()
    result = json.loads(saved)
    assert result["findings"]["baseline"]["missing_rebuilt_row"] == 1
    assert result["readback_checked"]
    assert result["inputs"]["candidate"]["rows"] == data.height
    assert main(args) == 2
    assert path.read_bytes() == saved


def test_incomplete_inputs_on_both_sides(bundle, tmp_path):
    data, args = bundle
    partial = data.filter(pl.col("game_id") != data["game_id"][0])
    for name in ("official", "candidate"):
        partial.write_parquet(tmp_path / name)
    assert main(args) == 1
    result = json.loads((tmp_path / "out/manifest.json").read_text())
    assert result["controls"] == ["readback_mismatch", "lost_baseline_keys"]
    assert result["findings"]["candidate"] == {"missing_official_game": 1, "missing_rebuilt_game": 1}


def test_duplicate_and_schema_drift(bundle, tmp_path):
    data, args = bundle
    pl.concat([data, data.head(1)]).with_columns(pl.col("team_score").cast(pl.String)).write_parquet(
        tmp_path / "candidate"
    )
    assert main(args) == 1
    result = json.loads((tmp_path / "out/manifest.json").read_text())
    assert "schema_changed" in result["controls"]
    assert result["findings"]["candidate"]["duplicate_rebuilt_key"] == 1


def test_corrupt_or_reused_source(bundle, tmp_path):
    _, args = bundle
    assert main([*args, "--official", str(tmp_path / "candidate")]) == 2
    (tmp_path / "candidate").write_bytes((tmp_path / "candidate").read_bytes()[:30])
    assert main(args) == 2
    assert not (tmp_path / "out").exists()


def test_reader_panic_is_an_input_failure(bundle, tmp_path, monkeypatch):
    _, args = bundle

    def panic(*args, **kwargs):
        raise pl.exceptions.PanicException("parquet decode failed")

    monkeypatch.setattr(pl, "read_parquet", panic)
    assert main(args) == 2
    assert not (tmp_path / "out").exists()


def test_shared_missing_side_even_with_matching_game_ids(bundle, tmp_path):
    data, args = bundle
    for name in ("candidate", "official", "readback"):
        data.slice(1).write_parquet(tmp_path / name)
    assert main(args) == 1
    result = json.loads((tmp_path / "out/manifest.json").read_text())
    assert not result["findings"]["candidate"]
    assert result["controls"] == ["lost_baseline_keys", "unexpected_team_count"]
    assert (
        pl.read_parquet(tmp_path / "out/lost-keys.parquet").rows() == data.select("game_id", "team_id").head(1).rows()
    )
