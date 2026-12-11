import polars as pl
import pytest

from tools.validation.registry import DatasetSpec, load_thresholds


def test_dataset_spec_defaults_are_not_shared():
    a = DatasetSpec(name="a", domain="nfl", parquet_glob="x", schema={})
    b = DatasetSpec(name="b", domain="nfl", parquet_glob="y", schema={})
    a.range_constraints["wp"] = (0.0, 1.0)
    assert b.range_constraints == {}  # default_factory, not a shared dict


def test_load_thresholds_returns_dict():
    t = load_thresholds("nfl")
    assert isinstance(t, dict)


def test_dataset_spec_has_leakage_fields_with_safe_defaults():
    a = DatasetSpec(name="a", domain="nfl", parquet_glob="x", schema={})
    assert a.lag_columns == () and a.cumulative_columns == ()
    assert a.group_key == "game_id"


def test_checkcontext_carries_leakage_fields():
    from sportsdataverse.validation.findings import CheckContext

    ctx = CheckContext(
        domain="nfl",
        dataset="d",
        schema={},
        lag_columns=("prev_ep",),
        cumulative_columns=("cum_epa",),
        group_key="game_id",
    )
    assert ctx.lag_columns == ("prev_ep",)
    assert ctx.cumulative_columns == ("cum_epa",)
    assert ctx.group_key == "game_id"


def test_lint_target_is_frozen_and_registry_exists():
    from tools.validation.registry import LINT_TARGETS, LintTarget

    t = LintTarget(name="x", path="${ROOT}/src", language="python")
    assert t.language == "python"
    assert isinstance(LINT_TARGETS, dict)


def test_lint_targets_registered():
    from tools.validation.registry import LINT_TARGETS

    assert "nfl_native_pbp" in LINT_TARGETS
    assert "sdv_nfl_ep_wp" in LINT_TARGETS
    assert LINT_TARGETS["nfl_native_pbp"].language == "python"
    assert LINT_TARGETS["sdv_nfl_ep_wp"].language == "python"
    # sdv-py's own source is repo-relative; nfl-data is env-rooted
    assert "${SDV_VALIDATION_NFL_DATA_ROOT}" in LINT_TARGETS["nfl_native_pbp"].path
    assert LINT_TARGETS["sdv_nfl_ep_wp"].path == "sportsdataverse/nfl/ep_wp.py"


def test_nfl_model_pbp_registered_with_oracle():
    from tools.validation.oracles import ORACLES
    from tools.validation.registry import DATASETS

    spec = DATASETS["nfl_model_pbp"]
    assert spec.join_keys == ("game_id", "play_id")
    assert spec.oracle_domain == "nfl"
    assert "${SDV_VALIDATION_NFL_DATA_ROOT}" in spec.parquet_glob
    assert ORACLES["nfl"]._source_glob is not None  # oracle now wired
    oracle = ORACLES["nfl"]
    assert set(oracle.column_map) == {"ep", "epa", "wp", "vegas_wp", "cp"}
    assert oracle.thresholds["ep"] == 0.99


def test_cfb_data_r_lint_target_registered():
    from tools.validation.registry import LINT_TARGETS

    assert "cfb_data_r" in LINT_TARGETS
    t = LINT_TARGETS["cfb_data_r"]
    assert t.language == "r"
    assert t.path == "${SDV_VALIDATION_DATA_ROOT}/R"


def test_expected_constant_columns_defaults_and_threads() -> None:
    from sportsdataverse.validation.findings import CheckContext
    from tools.validation.registry import DatasetSpec

    # default is empty
    assert DatasetSpec(name="t", domain="cfb", parquet_glob="x", schema={}).expected_constant_columns == ()
    assert CheckContext(domain="cfb", dataset="t", schema={}).expected_constant_columns == ()

    # _resolve_spec threads the spec value into the ctx
    from pathlib import Path

    from tools.validation.registry import _resolve_spec

    fixture = Path(__file__).parent / "fixtures" / "cfb_model_pbp_sample.parquet"
    spec = DatasetSpec(
        name="t",
        domain="cfb",
        parquet_glob=str(fixture),
        schema={"game_id": "Int64", "id": "Int64", "wp_before": "Float64"},
        oracle_domain="cfb",
        expected_constant_columns=("season", "division"),
    )
    _frame, ctx = _resolve_spec(spec)
    assert ctx.expected_constant_columns == ("season", "division")


def test_read_parquet_glob_heals_null_vs_string_dtype_divergence(tmp_path) -> None:
    # A sparse column all-null in one season's file (polars -> Null dtype) but
    # String in another. pl.read_parquet's strict multi-file concat rejects this
    # (SchemaError: incoming String != target Null); _read_parquet_glob must heal
    # it by supertyping to String. This is the nfl_model_pbp validation crash.
    from tools.validation.registry import _read_parquet_glob

    pl.DataFrame({"game_id": [1], "sparse": [None]}).write_parquet(tmp_path / "s2020.parquet")
    pl.DataFrame({"game_id": [2], "sparse": ["x"]}).write_parquet(tmp_path / "s2021.parquet")
    glob = str(tmp_path / "s*.parquet")

    # Strict read raises — proves the fixture reproduces the crash the fix targets.
    with pytest.raises(pl.exceptions.SchemaError):
        pl.read_parquet(glob)

    frame = _read_parquet_glob(glob)
    assert frame.height == 2
    assert frame.schema["sparse"] == pl.String
    assert set(frame["game_id"].to_list()) == {1, 2}


@pytest.mark.parametrize(
    ("first", "second", "strict"),
    [
        ({"game_id": [1]}, {"game_id": [2], "new_flag": [True]}, pl.exceptions.SchemaError),  # a season adds one
        ({"game_id": [1], "old": ["x"]}, {"game_id": [2]}, pl.exceptions.ColumnNotFoundError),  # a season drops one
    ],
    ids=["added", "dropped"],
)
def test_read_parquet_glob_unions_drifting_column_sets(tmp_path, first, second, strict) -> None:
    # #415: nfl_model_pbp 2026 carries 30 columns 2020-2025 lack; the old fallback raised "schema lengths
    # differ" and the CLI exited 1 with no findings. The union keeps every row and column, and records the fill.
    from tools.validation.registry import _partial_columns, _read_parquet_glob

    pl.DataFrame(first).write_parquet(tmp_path / "s2025.parquet")
    pl.DataFrame(second).write_parquet(tmp_path / "s2026.parquet")
    glob = str(tmp_path / "s*.parquet")
    with pytest.raises(strict):
        pl.read_parquet(glob)

    frame = _read_parquet_glob(glob).sort("game_id")
    extra = (set(first) ^ set(second)).pop()
    assert frame.height == 2 and set(frame.columns) == {"game_id", extra}
    assert frame[extra].null_count() == 1
    assert _partial_columns(glob) == {extra: (1, 2, extra == "new_flag")}  # added later vs dropped


@pytest.mark.parametrize(
    ("present", "want"),
    [
        ((False, False, True), (2, 3, True)),  # only the newest season has it: added later
        ((True, False, True), (1, 3, False)),  # a gap in the middle
        ((True, True, False), (1, 3, False)),  # the newest season dropped it
        ((False, True, False), (2, 3, False)),  # only a middle season
    ],
)
def test_partial_columns_tells_an_added_column_from_a_drop_or_gap(tmp_path, present, want) -> None:
    from tools.validation.registry import _partial_columns

    for year, has in zip((2024, 2025, 2026), present):
        pl.DataFrame({"game_id": [year], **({"x": [1]} if has else {})}).write_parquet(tmp_path / f"s{year}.parquet")
    assert _partial_columns(str(tmp_path / "s*.parquet")) == {"x": want}


def test_read_parquet_glob_with_no_match_is_file_not_found(tmp_path) -> None:
    from tools.validation.registry import _read_parquet_glob

    with pytest.raises(FileNotFoundError):
        _read_parquet_glob(str(tmp_path / "none_*.parquet"))


def test_partial_columns_warn_when_added_error_when_dropped_and_skip_the_sweep() -> None:
    from sportsdataverse.validation.findings import CheckContext, Severity
    from tools.validation.checks import schema_contract, sweep

    frame = pl.DataFrame({"game_id": [1, 2], "new_flag": [None, True], "epa": [0.5, None]})
    ctx = CheckContext(
        domain="nfl",
        dataset="toy",
        schema={"game_id": "Int64", "new_flag": "Boolean", "epa": "Float64"},
        partial_columns={"new_flag": (1, 2, True), "epa": (1, 2, False)},
    )
    found = {f.locator["column"]: f.severity for f in schema_contract.run("toy", frame, ctx)}
    assert found == {"new_flag": Severity.WARN, "epa": Severity.ERROR}  # the newest season dropping epa is loud
    assert not [f for f in sweep.run("toy", frame, ctx) if "new_flag" in f.message]
