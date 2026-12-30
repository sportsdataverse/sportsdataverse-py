import json

import polars as pl
import pytest

from tools.validation.checks import combo_drift
from sportsdataverse.validation.findings import CheckContext, Severity


def _ctx(dataset="cfb_pbp", domain="cfb"):
    return CheckContext(domain=domain, dataset=dataset, schema={})


def _frame(rows):
    return pl.DataFrame(rows)


@pytest.fixture
def snap(tmp_path, monkeypatch):
    """Point the check at a tiny two-flag snapshot instead of the real one."""
    monkeypatch.setattr(combo_drift, "_SNAPSHOT_DIR", tmp_path)
    monkeypatch.setitem(combo_drift.SIGNATURES, "toy", ("type.text", ("rush", "pass")))
    known = combo_drift.build_snapshot(
        "toy",
        _frame(
            [
                {"type.text": "Rush", "rush": True, "pass": False, "season": 2024},
                {"type.text": "Pass Reception", "rush": False, "pass": True, "season": 2024},
            ]
        ),
    )
    (tmp_path / "toy.json").write_text(json.dumps(known), encoding="utf-8")
    return known


def test_known_combinations_produce_no_findings(snap):
    frame = _frame(
        [
            {"type.text": "Rush", "rush": True, "pass": False, "season": 2025},
            {"type.text": "Pass Reception", "rush": False, "pass": True, "season": 2025},
        ]
    )
    assert combo_drift.run("toy", frame, _ctx("toy")) == []


def test_new_combination_is_warn_with_decoded_sample(snap):
    # a play flagged BOTH rush and pass has never been seen -> drift
    frame = _frame([{"type.text": "Rush", "rush": True, "pass": True, "season": 2025}])
    findings = combo_drift.run("toy", frame, _ctx("toy"))
    assert len(findings) == 1
    f = findings[0]
    assert f.severity is Severity.WARN and f.needs_judgment
    assert f.metric == 1.0
    assert f.sample[0]["decoded"] == "Rush: rush, pass"


def test_new_play_type_is_drift_even_with_known_flags(snap):
    frame = _frame([{"type.text": "Jet Sweep Reverse", "rush": True, "pass": False, "season": 2025}])
    findings = combo_drift.run("toy", frame, _ctx("toy"))
    assert len(findings) == 1
    assert "Jet Sweep Reverse" in findings[0].sample[0]["decoded"]


def test_null_flags_fold_to_zero_not_a_new_combination(snap):
    """An era predating a flag ships nulls; that must not mint a new combo."""
    frame = _frame([{"type.text": "Rush", "rush": True, "pass": None, "season": 2005}])
    assert combo_drift.run("toy", frame, _ctx("toy")) == []


def test_missing_signature_column_reports_instead_of_false_drift(snap):
    """Comparing against a different flag alphabet would call everything new."""
    frame = _frame([{"type.text": "Rush", "rush": True, "season": 2025}])  # no `pass`
    findings = combo_drift.run("toy", frame, _ctx("toy"))
    assert len(findings) == 1
    assert "comparison skipped" in findings[0].message
    assert findings[0].locator["missing_columns"] == ["pass"]


def test_unregistered_dataset_and_missing_snapshot_skip(snap, tmp_path, monkeypatch):
    frame = _frame([{"type.text": "Rush", "rush": True, "pass": False}])
    assert combo_drift.run("not_registered", frame, _ctx("not_registered")) == []
    monkeypatch.setitem(combo_drift.SIGNATURES, "no_snap", ("type.text", ("rush",)))
    assert combo_drift.run("no_snap", frame, _ctx("no_snap")) == []


def test_committed_cfb_pbp_snapshot_is_loadable_and_populated():
    """The shipped snapshot must be real: the 22-season combination inventory."""
    snapshot = combo_drift.load_snapshot("cfb_pbp")
    assert snapshot is not None
    assert snapshot["type_column"] == "type.text"
    assert len(snapshot["combos"]) > 100
    assert snapshot["n_rows"] > 1_000_000


def test_empty_snapshot_reports_instead_of_flagging_every_row(tmp_path, monkeypatch):
    """An empty snapshot is corrupt, not 'nothing known' -- comparing against it
    would mark every row as drift."""
    import json as _json

    monkeypatch.setattr(combo_drift, "_SNAPSHOT_DIR", tmp_path)
    monkeypatch.setitem(combo_drift.SIGNATURES, "toy", ("type.text", ("rush",)))
    (tmp_path / "toy.json").write_text(
        _json.dumps({"type_column": "type.text", "flags": ["rush"], "combos": {}}), encoding="utf-8"
    )
    frame = _frame([{"type.text": "Rush", "rush": True}, {"type.text": "Rush", "rush": False}])
    findings = combo_drift.run("toy", frame, _ctx("toy"))
    assert len(findings) == 1
    assert "no combinations" in findings[0].message
    assert findings[0].metric is None  # not a per-combination count


@pytest.fixture
def history(tmp_path, monkeypatch):
    """Decode the first observed signatures of the published 22-season inventory."""
    snapshot = combo_drift.load_snapshot("cfb_pbp")
    rows = []
    for signature, counts in list(snapshot["combos"].items())[:3]:
        label, *bits = signature.split("|")
        row = {field: bit == "1" for field, bit in zip(snapshot["flags"], bits, strict=True)}
        rows.append({"type.text": label, "season": counts["first"], **row})
    monkeypatch.setattr(combo_drift, "_SNAPSHOT_DIR", tmp_path)
    path = combo_drift.snapshot_path("cfb_pbp")
    path.write_text(json.dumps(snapshot), encoding="utf-8")
    return pl.DataFrame(rows), snapshot, path


def test_missing_type_and_empty_captures_warn_instead_of_passing(history):
    frame, _, _ = history
    assert combo_drift.run("cfb_pbp", frame, _ctx()) == []
    (missing,) = combo_drift.run("cfb_pbp", frame.drop("type.text"), _ctx())
    assert missing.locator["missing_columns"] == ["type.text"]
    (empty,) = combo_drift.run("cfb_pbp", frame.clear(), _ctx())
    assert "empty play frame" in empty.message


@pytest.mark.parametrize("damage", ["count", "span", "signature", "flags", "source", "duplicate"])
def test_damaged_inventory_cannot_masquerade_as_drift(history, damage):
    frame, snapshot, path = history
    key = next(iter(snapshot["combos"]))
    row = snapshot["combos"][key]
    if damage == "count":
        row["n"] += 1
    elif damage == "span":
        row["first"] = row["last"] + 1
    elif damage == "signature":
        snapshot["combos"][key[:-1] + "2"] = snapshot["combos"].pop(key)
    elif damage == "flags":
        snapshot["flags"].reverse()
    elif damage == "source":
        snapshot["dataset"] = "nfl_pbp"
    raw = json.dumps(snapshot)
    if damage == "duplicate":
        raw = '{"n_rows": 1,' + raw[1:]
    path.write_text(raw, encoding="utf-8")
    (problem,) = combo_drift.run("cfb_pbp", frame, _ctx())
    assert problem.metric is None and "comparison skipped" in problem.message


def test_damaged_flags_and_valid_new_plays_are_both_visible(history):
    frame, snapshot, path = history
    key = next(iter(snapshot["combos"]))
    snapshot["n_rows"] -= snapshot["combos"].pop(key)["n"]
    path.write_text(json.dumps(snapshot), encoding="utf-8")
    damaged = frame.with_columns(
        rush=pl.when(pl.int_range(pl.len()) == 1).then(2).otherwise(pl.col("rush").cast(pl.Int64))
    )
    invalid, drift = combo_drift.run("cfb_pbp", damaged, _ctx())
    assert invalid.locator == {"invalid_rows": 1, "invalid_columns": ["rush"]}
    assert drift.metric == 1 and drift.sample[0]["combo"] == key
    with pytest.raises(ValueError, match="malformed"):
        combo_drift.build_snapshot("cfb_pbp", damaged)


def test_drift_samples_distinguish_new_play_types_from_new_flag_sets(history):
    frame, snapshot, path = history
    for key in list(snapshot["combos"])[:2]:
        snapshot["n_rows"] -= snapshot["combos"].pop(key)["n"]
    path.write_text(json.dumps(snapshot), encoding="utf-8")
    (result,) = combo_drift.run("cfb_pbp", frame, _ctx())
    (again,) = combo_drift.run("cfb_pbp", frame.reverse(), _ctx())
    assert result.sample == again.sample
    assert [entry["new_type"] for entry in result.sample] == [True, False]
    assert result.sample[0]["first"] == result.sample[0]["last"] == 2009


def test_partial_refresh_preserves_committed_history(history, monkeypatch):
    from tools.validation import registry

    frame, _, path = history
    original = path.read_bytes()
    monkeypatch.setattr(registry, "resolve", lambda dataset: (frame, _ctx()))
    assert combo_drift._refresh("cfb_pbp") == 3
    assert path.read_bytes() == original
