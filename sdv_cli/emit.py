"""Write a command's result as a Rich table, JSON, NDJSON, CSV or Parquet.

Used by ``sdv call`` and ``sdv load``. polars is imported only when the result is a frame, so the docs
commands never pay for it.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Literal, Optional

from rich.console import Console

Format = Literal["table", "json", "ndjson", "csv", "parquet"]
FORMATS = ("table", "json", "ndjson", "csv", "parquet")
PREVIEW_ROWS = 20


def _as_polars(obj: Any) -> Any:
    """A polars DataFrame for a polars or pandas frame; ``None`` for anything else."""
    mod = type(obj).__module__.split(".")[0]
    if mod not in ("polars", "pandas"):
        return None
    import polars as pl

    if isinstance(obj, pl.DataFrame):
        return obj
    if isinstance(obj, pl.LazyFrame):
        return obj.collect()
    if mod == "pandas" and type(obj).__name__ == "DataFrame":
        return pl.from_pandas(obj)
    return None


def _json_cell(value: Any) -> str:
    # a List cell arrives as a polars Series
    return json.dumps(value.to_list() if hasattr(value, "to_list") else value, default=str, ensure_ascii=False)


def _flat(df: Any) -> Any:
    """CSV has no nested values: write list and struct columns as JSON text."""
    import polars as pl

    nested = [n for n, t in df.schema.items() if isinstance(t, (pl.List, pl.Array, pl.Struct))]
    if not nested:
        return df
    return df.with_columns(pl.col(n).map_elements(_json_cell, return_dtype=pl.String) for n in nested)


def _write_text(text: str, output: Optional[Path]) -> None:
    if output is None:
        sys.stdout.write(text if text.endswith("\n") else text + "\n")
    else:
        output.write_text(text, encoding="utf-8", newline="")  # keep the writer's own line endings


def _rows(df: Any) -> Any:
    # write_json turns NaN and inf into null; json.dumps would write bare NaN, which is not JSON
    return json.loads(df.write_json())


def _json_default(value: Any) -> Any:
    """``json.dumps`` fallback: a frame, at any depth, becomes its rows and a Series its values, never their repr."""
    df = _as_polars(value)
    if df is not None:
        return _rows(df)
    return value.to_list() if hasattr(value, "to_list") else str(value)


def _holds_frame(obj: Any) -> bool:
    if isinstance(obj, (dict, list, tuple)):
        return any(_holds_frame(v) for v in (obj.values() if isinstance(obj, dict) else obj))
    return _as_polars(obj) is not None


def _print_table(df: Any, console: Console, formats: str = "csv/json/ndjson/parquet") -> None:
    from sdv_cli.render import frame_table

    console.print(frame_table(df, PREVIEW_ROWS, max_cols=max(4, console.width // 12), formats=formats))


def _emit_frames(obj: Any, fmt: Format, output: Optional[Path], console: Console) -> None:
    """Write a dict or list that holds frames: ``{"players": <frame>, "teams": <frame>}``."""
    if fmt == "json":
        _write_text(json.dumps(obj, indent=2, default=_json_default), output)
        return
    if fmt != "table":
        raise ValueError(f"--format {fmt} writes one table; this result holds several, so use --format json")
    if output is not None:
        raise ValueError("--format table prints to the terminal; use --format json with --output")
    for name, value in obj.items() if isinstance(obj, dict) else enumerate(obj):
        console.print(str(name), style="bold", markup=False)
        df = _as_polars(value)
        if df is not None:
            _print_table(df, console, "json")
        else:
            console.print(json.dumps(value, indent=2, default=_json_default), markup=False)


def emit(obj: Any, fmt: Format, output: Optional[Path], console: Console) -> None:
    """Write ``obj`` in ``fmt`` to ``output`` (a path) or stdout.

    Args:
        obj: A polars/pandas DataFrame, a dict or list of them (json writes every frame's rows under its
            name, table previews each one), or anything JSON-serializable (dicts, lists, scalars).
        fmt: table (a Rich preview of the first rows, with the shape), json, ndjson, csv or parquet.
        output: Where to write; ``None`` is stdout. Parquet needs a path.
        console: The Rich console for ``table``.

    Returns:
        None. The result goes to ``output`` or stdout (the table to ``console``).

    Raises:
        ValueError: Parquet without ``output``, table with ``output``, csv/parquet for a result that
            is not a frame, or ndjson for a result that holds several frames.
    """
    df = _as_polars(obj)
    if df is None:
        if _holds_frame(obj):
            _emit_frames(obj, fmt, output, console)
            return
        if fmt in ("csv", "parquet"):
            raise ValueError(f"--format {fmt} needs a table result; this one is {type(obj).__name__}")
        if fmt == "ndjson" and isinstance(obj, list):
            _write_text("\n".join(json.dumps(r, default=_json_default) for r in obj), output)
        else:
            _write_text(json.dumps(obj, indent=2, default=_json_default), output)
        return
    if fmt == "parquet":
        if output is None:
            raise ValueError("--format parquet needs --output PATH")
        df.write_parquet(output)
    elif fmt == "csv":
        _write_text(_flat(df).write_csv(), output)
    elif fmt == "ndjson":
        _write_text(df.write_ndjson(), output)
    elif fmt == "json":
        _write_text(json.dumps(_rows(df), indent=2), output)
    else:
        if output is not None:
            raise ValueError("--format table prints to the terminal; pick csv, json, ndjson or parquet for --output")
        _print_table(df, console)
