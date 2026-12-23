"""Keep dual-backend parsers honest at their public signatures and on real data."""

import ast
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse import _common_espn_parsers as espn
from tests.conftest import load_fixture

ROOT = Path(__file__).resolve().parents[2]


def test_no_polars_only_return_for_backend_switch() -> None:
    offenders = []
    for path in (ROOT / "sportsdataverse").rglob("*.py"):
        raw = path.read_bytes()
        if b"return_as_pandas" not in raw:
            continue
        for node in ast.parse(raw, filename=str(path)).body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.name.startswith("_"):
                continue
            if not any(arg.arg == "return_as_pandas" for arg in (*node.args.args, *node.args.kwonlyargs)):
                continue
            if any(ast.unparse(dec).split(".")[-1].lstrip("_") == "overload" for dec in node.decorator_list):
                continue
            if node.returns and ast.unparse(node.returns) in {"pl.DataFrame", "polars.DataFrame"}:
                offenders.append(f"{path.relative_to(ROOT)}:{node.name}")
    assert not offenders, f"Declare both backends, including runtime boolean flags: {offenders}"


@pytest.mark.parametrize(
    "parse, fixture",
    [
        (espn.parse_fpi, "fpi_nba"),
        (espn.parse_weekly_powerindex, "season_week_powerindex_nfl"),
    ],
)
def test_power_indexes_keep_arrow_columns(parse, fixture):
    payload = load_fixture("espn", fixture)
    default = parse(payload)
    pandas = parse(payload, return_as_pandas=True)
    assert isinstance(default, pl.DataFrame) and default.height
    pd.testing.assert_frame_equal(pandas, default.to_pandas(use_pyarrow_extension_array=True))
