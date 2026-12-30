"""Exercise the local release gate with captured ESPN rows and damaged copies."""

import hashlib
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


def test_candidate_and_baseline_findings_are_compared_as_multisets(bundle, tmp_path):
    data, args = bundle
    bad = data.head(1).with_columns(team_id=pl.lit(None, dtype=data.schema["team_id"]))
    pl.concat([data, bad, bad]).write_parquet(tmp_path / "baseline")
    pl.concat([data, bad]).with_columns(team_score=pl.col("team_score") + 1).write_parquet(tmp_path / "candidate")
    assert main(args) == 1
    out = tmp_path / "out"
    receipt = json.loads((out / "manifest.json").read_bytes())
    assert receipt["finding_changes"] == {"introduced": data.height, "retained": 1, "disappeared": 1}
    assert receipt["findings"]["readback"]["difference"] == data.height
    assert receipt["outputs"] == {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in out.glob("*.parquet")}
    invalid = pl.read_parquet(out / "finding-changes.parquet").filter(kind="invalid_rebuilt_key")
    assert invalid.select("baseline", "candidate").rows() == [(2, 1)]


def test_readback_bytes_and_semantics_are_distinct(bundle, tmp_path):
    data, args = bundle
    data.reverse().write_parquet(tmp_path / "readback")
    assert main(args) == 1
    receipt = json.loads((tmp_path / "out/manifest.json").read_bytes())
    assert receipt["controls"] == ["readback_mismatch"]
    assert not receipt["findings"]["readback"]
    assert not any(receipt["finding_changes"].values())


def test_release_checks_independent_participation_and_team_sums(bundle, tmp_path):
    teams, args = bundle
    players = (
        pl.read_parquet(FIX / "mbb_player_box.parquet")
        .filter(~pl.col("did_not_play"))
        .select("game_id", "team_id", player_id=pl.col("athlete_id"), team_score=pl.col("points"))
    )
    roster = players.select("game_id", "team_id", "player_id")
    roster.write_parquet(tmp_path / "roster")
    teams.write_parquet(tmp_path / "teams")
    for name in ("baseline", "candidate", "readback", "official"):
        players.slice(1).write_parquet(tmp_path / name)
    args.extend(["--player", "--expected-keys", str(tmp_path / "roster"), "--team-totals", str(tmp_path / "teams")])
    assert main(args) == 1
    result = json.loads((tmp_path / "out/manifest.json").read_bytes())
    assert result["inputs"]["expected_keys"]["rows"] == players.height
    assert result["inputs"]["team_totals"]["rows"] == teams.height
    for source in ("baseline", "candidate", "readback"):
        assert result["findings"][source]["missing_rebuilt_participant"] == 1
        assert result["findings"][source]["unverified_rebuilt_sum"] == 1
    assert main([*args, "--team-totals", str(tmp_path / "roster"), "--out", str(tmp_path / "other")]) == 2


def test_release_bundle_checks_player_reference_columns(bundle, tmp_path):
    from tools.validation import release_bundle

    teams, args = bundle
    players = (
        pl.read_parquet(FIX / "mbb_player_box.parquet")
        .filter(~pl.col("did_not_play"))
        .select("game_id", "team_id", player_id=pl.col("athlete_id"), team_score=pl.col("points"))
    )
    for name in ("baseline", "candidate", "readback", "official"):
        players.write_parquet(tmp_path / name)
    players.select("game_id", "team_id", "player_id").write_parquet(tmp_path / "keys")
    teams.write_parquet(tmp_path / "totals")
    args.extend(["--player", "--expected-keys", str(tmp_path / "keys"), "--team-totals", str(tmp_path / "totals")])
    assert main(args) == 0
    command = ["--expect", "mbb-2026", "--reports", str(tmp_path / "out")]
    assert release_bundle.main(command) == 0
    path = tmp_path / "out/manifest.json"
    raw = path.read_bytes()
    for role in ("expected_keys", "team_totals"):
        receipt = json.loads(raw)
        receipt["inputs"][role]["schema"].pop()
        path.write_text(json.dumps(receipt))
        assert release_bundle.main(command) == 2


@pytest.mark.parametrize("damage", ["lost-keys", "team-counts", "controls", "status", "inventory"])
def test_replay_checks_coverage_files(bundle, tmp_path, damage):
    import shutil
    from tools.validation.release_bundle import main as verify

    data, args = bundle
    data.slice(1).write_parquet(tmp_path / "candidate")
    assert main(args) == 1
    out = tmp_path / "out"
    path = out / "manifest.json"
    meta = json.loads(path.read_bytes())
    saved = out / "inputs"
    saved.mkdir()
    for role in meta["inputs"]:
        shutil.copyfile(tmp_path / role, saved / (role + ".parquet"))
    command = ["--expect", meta["dataset"], "--reports", str(out), "--verify-inputs"]
    assert verify(command) == 1
    if damage == "status":
        meta["status"] = "clean"
    elif damage == "controls":
        meta["controls"] = []
    elif damage == "inventory":
        (out / "lost-keys.parquet").unlink()
        del meta["outputs"]["lost-keys.parquet"]
    else:
        file = out / (damage + ".parquet")
        pl.read_parquet(file).clear().write_parquet(file)
        meta["outputs"][file.name] = hashlib.sha256(file.read_bytes()).hexdigest()
    path.write_text(json.dumps(meta))
    assert verify(command) == 2


def test_bundle_locates_discrepancies_without_counting_unidentified_games(bundle, tmp_path, capsys):
    from tools.validation.release_bundle import main as verify

    data, args = bundle
    first = data.head(1)
    bad = first.with_columns(game_id=pl.lit(None, dtype=data.schema["game_id"]))
    changed = first.with_columns(team_score=pl.col("team_score") + 1)
    pl.concat([changed, data.slice(1), bad, bad]).write_parquet(tmp_path / "candidate")
    assert main(args) == 1
    assert verify(["--expect", "mbb-2026", "--reports", str(tmp_path / "out")]) == 1
    impact = json.loads(capsys.readouterr().out.splitlines()[-1])["impact"]["mbb-2026"]
    assert impact["baseline"]["finding_rows"] == 0
    assert impact["readback"]["missing_game_id"] == 2
    current = impact["candidate"]
    assert current["finding_rows"] == 3 and current["missing_game_id"] == 2
    assert current["affected_games"] == 1 and current["game_sample"] == [str(first["game_id"][0])]
    assert current["by_kind_and_stat"] == [
        {"kind": "difference", "stat": "team_score", "len": 1},
        {"kind": "invalid_rebuilt_key", "stat": None, "len": 2},
    ]
