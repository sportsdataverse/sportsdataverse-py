from __future__ import annotations

from pathlib import Path

import polars as pl

from tools.validation.checks import schema_contract
from sportsdataverse.validation.findings import CheckContext, Severity


def _ctx(**kw):
    base = dict(
        domain="nfl",
        dataset="nfl_pbp",
        schema={"game_id": "Int64", "epa": "Float64"},
        required_columns=("game_id",),
        join_keys=("game_id",),
    )
    base.update(kw)
    return CheckContext(**base)


def test_join_key_dtype_mismatch_is_error():
    frame = pl.DataFrame({"game_id": ["1", "2"], "epa": [0.1, 0.2]})  # str, expected Int64
    findings = schema_contract.run("nfl_pbp", frame, _ctx())
    hits = [f for f in findings if f.locator.get("is_join_key")]
    assert len(hits) == 1
    assert hits[0].severity is Severity.ERROR
    assert hits[0].expected == "Int64" and hits[0].actual == "String"


def test_missing_column_is_error():
    frame = pl.DataFrame({"epa": [0.1, 0.2]})  # game_id absent
    findings = schema_contract.run("nfl_pbp", frame, _ctx())
    assert any(f.severity is Severity.ERROR and "missing" in f.message for f in findings)


def test_extra_column_is_error():
    frame = pl.DataFrame({"game_id": [1, 2], "epa": [0.1, 0.2], "extra": [0, 1]})
    findings = schema_contract.run("nfl_pbp", frame, _ctx())
    assert any(f.severity is Severity.ERROR and "unexpected" in f.message for f in findings)


def test_null_in_required_column_is_error():
    frame = pl.DataFrame({"game_id": [1, None], "epa": [0.1, 0.2]})
    findings = schema_contract.run("nfl_pbp", frame, _ctx())
    assert any(
        f.severity is Severity.ERROR and "null" in f.message and f.locator.get("column") == "game_id" for f in findings
    )


def test_clean_frame_yields_no_findings():
    frame = pl.DataFrame({"game_id": [1, 2], "epa": [0.1, 0.2]})
    assert schema_contract.run("nfl_pbp", frame, _ctx()) == []


def test_required_values_on_captured_boxes():
    data = pl.read_parquet(Path(__file__).parent / "fixtures/bball_box_parity/mbb_team_box.parquet").select(
        pl.col("game_id").cast(pl.String), pl.col("team_score").cast(pl.Float64)
    )
    schema = {name: str(dtype) for name, dtype in data.schema.items()}

    def check(frame, **overrides):
        return schema_contract.run("mbb", frame, _ctx(schema=schema, required_columns=tuple(schema), **overrides))

    assert check(data) == []
    assert any("no rows" in f.message for f in check(data.clear()))
    damaged = data.with_columns(
        pl.when(pl.int_range(pl.len()) == 0).then(pl.lit("  ")).otherwise(pl.col("game_id")).alias("game_id"),
        pl.when(pl.int_range(pl.len()) == 1).then(float("nan")).otherwise(pl.col("team_score")).alias("team_score"),
    )
    findings = check(damaged)
    assert {f.locator["first_row"] for f in findings} == {0, 1}
    assert all(f.severity is Severity.ERROR and f.metric == 1 for f in findings)
    assert any("invalid partial" in f.message for f in check(data, partial_columns={"game_id": (2, 1, True)}))
    del schema["team_score"]
    missing = schema_contract.run("mbb", data.drop("team_score"), _ctx(schema=schema, required_columns=("team_score",)))
    assert any("missing" in f.message and "team_score" in f.message for f in missing)
