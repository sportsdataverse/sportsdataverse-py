"""Audit real MBB release checks and damaged receipts."""

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import release_bundle, release_check


@pytest.fixture
def receipt(tmp_path):
    out = tmp_path / "out"
    data = pl.read_parquet(Path(__file__).parent / "fixtures/bball_box_parity/mbb_team_box.parquet").select(
        "game_id", "team_id", "team_score"
    )
    args = [
        "--dataset",
        "mbb",
        "--producer",
        "a" * 40,
        "--library",
        "b" * 40,
        "--stats",
        "team_score",
        "--out",
        str(out),
    ]
    for name in ("official", "candidate", "baseline", "readback", "finals"):
        path = tmp_path / name
        (data.select("game_id").unique() if name == "finals" else data).write_parquet(path)
        args.extend(["--" + name, str(path)])
    assert release_check.main(args) == 0
    path = out / "manifest.json"
    meta = json.loads(path.read_bytes())
    # Also exercise a receipt upgraded from the original unhashed format.
    if "outputs" not in meta:
        (out / "readback.parquet").write_bytes((out / "candidate.parquet").read_bytes())
        changes = pl.read_parquet(out / "candidate.parquet").select(
            pl.col("kind").is_not_null().cast(pl.Int64).alias(k) for k in ("introduced", "retained", "disappeared")
        )
        changes.write_parquet(out / "finding-changes.parquet")
        meta["finding_changes"] = {k: changes[k].sum() for k in changes.columns}
        meta["findings"]["readback"] = {}
        meta["outputs"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in out.glob("*.parquet")}
        path.write_text(json.dumps(meta))
    return ["--expect", "mbb", "--reports", str(out)], path, meta


def test_expected_inventory(receipt, capsys):
    args, path, _ = receipt
    assert release_bundle.main(args) == 0
    assert release_bundle.main([*args, str(path.parent)]) == 2
    assert release_bundle.main(["--expect", "wbb", *args[2:]]) == 2
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert result["missing"] == ["wbb"] and result["unexpected"] == ["mbb"]
    assert release_bundle.main([*args, str(path.parent / "missing")]) == 2
    assert "mbb" in json.loads(capsys.readouterr().out)["reports"]


def test_changed_receipt(receipt):
    args, path, meta = receipt
    path.write_text(json.dumps(dict(meta, readback_checked=False)))
    assert release_bundle.main(args) == 1
    path.write_text(json.dumps({k: v for k, v in meta.items() if k != "outputs"}))
    assert release_bundle.main(args) == 1
    path.write_text(json.dumps(meta))
    detail = path.parent / "candidate.parquet"
    detail.write_bytes(detail.read_bytes()[:32])
    assert release_bundle.main(args) == 2
    detail.unlink()
    assert release_bundle.main(args) == 2


def test_invalid_counts_and_source_metadata(receipt):
    args, path, meta = receipt
    path.write_text(json.dumps(dict(meta, findings={"baseline": {}, "readback": {}, "candidate": {"difference": 1}})))
    assert release_bundle.main(args) == 2
    meta["inputs"]["candidate"]["rows"] = False
    path.write_text(json.dumps(meta))
    assert release_bundle.main(args) == 2


@pytest.mark.parametrize("value", [None, -1, 0.5, 1])
def test_rehashed_inconsistent_change_counts(receipt, value):
    args, path, meta = receipt
    detail = path.parent / "finding-changes.parquet"
    # Damage the receipt with an unsubstantiated change to one row.
    rows = pl.read_parquet(path.parent / "candidate.parquet")
    changed = pl.DataFrame({"introduced": [0], "retained": [0], "disappeared": [value]})
    assert not rows.height
    changed.write_parquet(detail)
    meta["outputs"][detail.name] = hashlib.sha256(detail.read_bytes()).hexdigest()
    meta["finding_changes"]["disappeared"] = value or 0
    path.write_text(json.dumps(meta))
    assert release_bundle.main(args) == 2


def test_recheck_schema_without_trusting_status(receipt):
    args, path, meta = receipt
    base = meta["inputs"]["baseline"]
    base["schema"].reverse()
    path.write_text(json.dumps(meta))
    assert release_bundle.main(args) == 1
    base["schema"] = "broken"
    path.write_text(json.dumps(meta))
    assert release_bundle.main(args) == 2


def test_empty_historical_release_still_checks_candidate_and_readback(tmp_path):
    data = pl.read_parquet(Path(__file__).parent / "fixtures/bball_box_parity/mbb_team_box.parquet").select(
        "game_id", "team_id", "team_score"
    )
    out = tmp_path / "first"
    args = [
        "--dataset",
        "mbb",
        "--producer",
        "a" * 40,
        "--library",
        "b" * 40,
        "--stats",
        "team_score",
        "--out",
        str(out),
    ]
    for name, frame in (
        ("baseline", data.clear()),
        ("readback", data),
        ("candidate", data),
        ("official", data),
        ("finals", data.select("game_id").unique()),
    ):
        frame.write_parquet(tmp_path / name)
        args.extend(["--" + name, str(tmp_path / name)])
    assert release_check.main(args) == 0
    command = ["--expect", "mbb", "--reports", str(out)]
    assert release_bundle.main(command) == 0
    path = out / "manifest.json"
    meta = json.loads(path.read_bytes())
    assert meta["inputs"]["baseline"]["rows"] == 0 and meta["findings"]["baseline"]
    meta["inputs"]["baseline"]["rows"] = -1
    path.write_text(json.dumps(meta))
    assert release_bundle.main(command) == 2


@pytest.mark.parametrize("damage", ["game", "team", "multiplicity", "stat", "grain", "inventory"])
def test_rehashed_evidence_requires_the_original_findings(receipt, tmp_path, damage):
    args, _, _ = receipt
    out = tmp_path / "repair"
    cmd = [
        "--dataset",
        "mbb",
        "--producer",
        "a" * 40,
        "--library",
        "b" * 40,
        "--stats",
        "team_score",
        "--out",
        str(out),
    ]
    baseline = tmp_path / "baseline"
    pl.read_parquet(baseline).slice(1).write_parquet(baseline)
    for name in ("official", "candidate", "baseline", "readback", "finals"):
        cmd.extend(["--" + name, str(tmp_path / name)])
    assert release_check.main(cmd) == 0
    args[-1] = str(out)
    assert release_bundle.main(args) == 0
    path = out / "manifest.json"
    meta = json.loads(path.read_bytes())
    if damage == "inventory":
        meta["findings"]["other"] = {}
    else:
        name = "baseline.parquet" if damage in {"stat", "grain"} else "finding-changes.parquet"
        file = out / name
        rows = pl.read_parquet(file)
        if damage in {"team", "game"}:
            key = damage + "_id"
            rows = rows.with_columns(pl.lit(None, dtype=rows.schema[key]).alias(key))
        elif damage == "multiplicity":
            rows = rows.with_columns((pl.col("baseline") + 1).alias("baseline"))
        elif damage == "grain":
            rows = rows.drop("team_id")
        else:
            rows = rows.with_columns(stat=pl.lit("assists"))
        rows.write_parquet(file)
        meta["outputs"][name] = hashlib.sha256(file.read_bytes()).hexdigest()
    path.write_text(json.dumps(meta))
    assert release_bundle.main(args) == 2


@pytest.mark.parametrize(
    ("role", "change", "code"),
    [
        ("expected_keys", "missing_team", 2),
        ("expected_keys", "mistyped", 1),
        ("expected_keys", "short", 1),
        ("finals", "short", 1),
        ("team_totals", "invalid_level", 2),
        ("unexpected", "unknown", 2),
    ],
)
def test_reference_contract(receipt, role, change, code):
    args, path, meta = receipt
    inputs = meta["inputs"]
    inputs["expected_keys"] = json.loads(json.dumps(inputs["candidate"]))
    assert release_bundle.main(args) == 0
    if change == "missing_team":
        inputs[role]["schema"] = [pair for pair in inputs[role]["schema"] if pair[0] != "team_id"]
    elif change == "mistyped":
        inputs[role]["schema"][0][1] = "Boolean"
    elif change == "short":
        inputs[role]["rows"] += 1
    else:
        inputs[role] = inputs["candidate"]
    path.write_text(json.dumps(meta))
    assert release_bundle.main(args) == code


@pytest.mark.parametrize(
    ("field", "other"),
    [
        ("producer", "c" * 40),
        ("library", "d" * 40),
        ("model", "new"),
        ("level", "player"),
        ("stats", ["team_score", "assists"]),
    ],
)
def test_expected_release_plan(receipt, tmp_path, capsys, field, other):
    args, _, meta = receipt
    plan = tmp_path / "plan.json"
    args.extend(["--plan", str(plan)])
    entry = {k: meta[k] for k in ("producer", "library", "model", "level", "stats")}
    plan.write_text(json.dumps({"mbb": entry}))
    assert release_bundle.main(args) == 0
    entry[field] = other
    plan.write_text(json.dumps({"mbb": entry}))
    assert release_bundle.main(args) == 1
    assert json.loads(capsys.readouterr().out.splitlines()[-1])["reports"]["mbb"] == ["plan mismatch: " + field]
    entry.pop(field)
    plan.write_text(json.dumps({"mbb": entry}))
    assert release_bundle.main(args) == 2
    plan.write_text('{"mbb":{}, "mbb":{}}')
    assert release_bundle.main(args) == 2


@pytest.fixture
def retained_inputs(receipt, tmp_path):
    import shutil

    args, path, meta = receipt
    sources = path.parent / "inputs"
    sources.mkdir()
    for role in meta["inputs"]:
        shutil.copyfile(tmp_path / role, sources / (role + ".parquet"))
    return [*args, "--verify-inputs"], path, meta, sources


@pytest.mark.parametrize("damage", ["missing", "extra", "alias", "sha256", "rows", "schema"])
def test_retained_input_bytes(retained_inputs, damage):
    args, path, meta, sources = retained_inputs
    assert release_bundle.main(args) == 0
    official = sources / "official.parquet"
    if damage == "missing":
        official.unlink()
    elif damage == "extra":
        (sources / "other.parquet").write_bytes(official.read_bytes())
    elif damage == "alias":
        official.unlink()
        official.hardlink_to(sources / "candidate.parquet")
    elif damage == "sha256":
        pl.read_parquet(official).reverse().write_parquet(official)
    else:
        record = meta["inputs"]["official"]
        if damage == "rows":
            record["rows"] += 1
        else:
            record["schema"].reverse()
        path.write_text(json.dumps(meta))
    assert release_bundle.main(args) == 2


@pytest.mark.parametrize("role", ["baseline", "candidate", "official", "readback", "finals", "expected_keys"])
def test_new_inputs_cannot_reuse_old_findings(retained_inputs, role, capsys):
    args, path, meta, sources = retained_inputs
    file = sources / (role + ".parquet")
    if role == "expected_keys":
        data = pl.read_parquet(sources / "candidate.parquet").select("game_id", "team_id")
        # Same row count, but one participant belongs to a different team.
        data = data.with_columns(team_id=pl.col("team_id") + 100000)
    elif role == "finals":
        data = pl.read_parquet(file).slice(1)
    else:
        data = pl.read_parquet(file).with_columns(team_score=pl.col("team_score") + 1)
    data.write_parquet(file)
    _, meta["inputs"][role] = release_check.read_input(file)
    path.write_text(json.dumps(meta))
    assert release_bundle.main(args) == 2
    assert "stale findings" in json.loads(capsys.readouterr().out.splitlines()[-1])["invalid"][0]["error"]
