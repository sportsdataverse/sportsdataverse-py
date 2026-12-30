"""Private helpers shared by the pandas-hop parser modules (task 6.1, A-N15).

Kalshi, Polymarket, OpenLigaDB and TheSportsDB share row normalization.
The providers select the records and identify which columns carry text IDs.

The helpers below also share bodies that were byte-identical across ``mlb/mlb_api_parsers.py``, the four
``nhl/nhl_*_parsers.py`` modules and ``_common_espn_parsers.py``. Each module still binds the old
private name, so ``module._empty_frame`` and friends keep working.

``_to_output`` is not here: since the dtype contract (task 5.2) each module's copy differs, in the id cast,
its warning label and its ``text_ids``. ``_flatten_rows`` is not here either: it is AST-identical in the MLB and
NHL api-web modules but late-binds that module's own ``_to_output``.
"""

from __future__ import annotations

import json
import math
import re
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _error_envelope_code

__all__: list[str] = []

# What ``pl.from_pandas`` raises on a mixed-type object column: pyarrow's ArrowInvalid (ValueError),
# ArrowTypeError (TypeError), ArrowNotImplementedError (NotImplementedError), or a polars error.
_FROM_PANDAS_ERRORS = (TypeError, ValueError, NotImplementedError, pl.exceptions.PolarsError)


def _with_parent_fields(parent: dict[str, Any], child: dict[str, Any]) -> dict[str, Any]:
    """Keep parent columns first and authoritative, including explicit nulls."""
    row = parent.copy()
    for name, value in child.items():
        row.setdefault(name, value)
    return row


def _snake_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename ``df``'s columns in place to snake_case, dots to underscores, and return it."""
    df.columns = [underscore(c).replace(".", "_") for c in df.columns]
    return df


def _empty_frame(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Return an appropriately-typed empty frame."""
    df = pd.DataFrame()
    return df if return_as_pandas else pl.DataFrame()


def _leaves(record: dict[Any, Any], sep: str, tops: set[str], prefix: str = "") -> dict[str, Any]:
    """``record`` flattened to its leaves under the names ``pd.json_normalize`` gives them, ``tops`` keys only."""
    out: dict[str, Any] = {}
    for key, value in record.items():
        if not prefix and str(key) not in tops:
            continue
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            out.update(_leaves(value, sep, tops, f"{name}{sep}"))
        else:
            out[name] = value
    return out


def _whole_numbers(df: pd.DataFrame, records: list[Any], sep: str = ".", prefix: str = "") -> pd.DataFrame:
    """Give the integer columns a gap turned into floats back their type, as pandas' nullable ``Int64``.

    pandas stores an integer column with one missing cell as ``float64``, so a single absent key decided
    whether a count came out Int64 or Float64. ``records`` are the source rows of ``df``, one per row: a
    column moves only when every value they carry for it is a JSON integer. One real decimal (``4.5``, and
    ``5.0`` too) leaves it Float64. The cells are read from the source, so an integer above 2**53 is exact.

    Args:
        df: The frame pandas built from ``records``, before any column is renamed.
        records: The source rows, in ``df``'s order.
        sep: The separator ``df``'s nested column names were joined with.
        prefix: The ``record_prefix`` on ``df``'s column names.

    Returns:
        ``df``, with those columns replaced in place.
    """
    # An ambiguous source name cannot identify a single series to restore.
    unique = df.columns[~df.columns.duplicated(keep=False)]
    gapped = [c for c in unique if isinstance(c, str) and c.startswith(prefix) and df[c].dtype == "float64"]
    gapped = [c for c in gapped if df[c].isna().any() and df[c].notna().any()]
    if not gapped or len(records) != len(df):
        return df
    names = [c[len(prefix) :] for c in gapped]
    tops = {str(k) for r in records if isinstance(r, dict) for k in r}
    tops = {t for t in tops if any(n == t or n.startswith(f"{t}{sep}") for n in names)}
    rows = [_leaves(r, sep, tops) if isinstance(r, dict) else {} for r in records]
    for column, name in zip(gapped, names, strict=False):
        cells = [r.get(name) for r in rows]
        cells = [None if isinstance(v, float) and math.isnan(v) else v for v in cells]
        present = [v for v in cells if v is not None]
        if not all(type(v) is int and -(2**63) <= v < 2**63 for v in present):
            continue
        if df[column].dropna().tolist() == [float(v) for v in present]:  # else the cells are not this column's source
            df[column] = pd.array(cells, dtype="Int64")
    return df


def _rows_frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    """``pd.DataFrame(rows)`` whose integer columns stay integers when a row lacks the key."""
    return _whole_numbers(pd.DataFrame(rows), rows)


def _json_normalize(
    data: Any, record_path: str | None = None, *, sep: str = ".", record_prefix: str = "", **kwargs: Any
) -> pd.DataFrame:
    """``pd.json_normalize`` whose integer columns stay integers when a record lacks the key.

    Every parser flattens through this one, never through pandas directly
    (``tests/test_whole_number_columns.py`` holds the package to it).

    Args:
        data: The record, or the list of records.
        record_path: The one key of ``data`` that holds the rows, as in pandas.
        sep: The separator between nested keys.
        record_prefix: The prefix of the row columns, as in pandas.
        **kwargs: Passed to pandas (``meta``, ``meta_prefix``, ``errors``).

    Returns:
        The flattened frame: integer columns with a gap are nullable ``Int64``, all others as pandas has them.
    """
    if record_path is None:
        df = pd.json_normalize(data, sep=sep, **kwargs)
        records = [data] if isinstance(data, dict) else data
    else:
        df = pd.json_normalize(data, record_path, sep=sep, record_prefix=record_prefix or None, **kwargs)
        parents = [data] if isinstance(data, dict) else data
        records = [row for parent in parents for row in parent[record_path] or []]
    return _whole_numbers(df, records, sep, record_prefix)


def _as_dict(payload: Any) -> dict:
    """``payload`` when it is a data object; ``{}`` for a non-dict body or an error envelope."""
    return payload if isinstance(payload, dict) and _error_envelope_code(payload) is None else {}


def _encode_nested(value: Any) -> Any:
    """Keep nested lists and objects in one cell as JSON."""
    return json.dumps(value) if isinstance(value, (list, dict)) else value


def _normalize_rows(rows: list[dict[str, Any]], *, text_ids: re.Pattern[str]) -> pl.DataFrame:
    """Flatten provider records, preserving source order and the provider's text ID policy."""
    if not rows:
        return pl.DataFrame()
    pdf = _json_normalize(rows, sep="_")
    pdf.columns = [underscore(str(c)) for c in pdf.columns]
    # Different keys can collapse to one name. Keep the first so pdf[name] is a Series.
    if pdf.columns.duplicated().any():
        pdf = pdf.loc[:, ~pdf.columns.duplicated()]
    for name in pdf.columns:
        col = pdf[name]
        if col.dtype == object:
            col = col.map(_encode_nested)
            # Missing keys become NaN. Counting them as a second type would
            # stringify a boolean column as soon as one record omitted it.
            present = col[col.notna()]
            if present.map(type).nunique() > 1:
                col = col.map(lambda v: v if v is None or (isinstance(v, float) and math.isnan(v)) else str(v))
            pdf[name] = col

    df = pl.from_pandas(pdf)
    ids = []
    for name, dtype in df.schema.items():
        if not text_ids.search(name) or dtype == pl.String:
            continue
        expr = pl.col(name)
        if dtype.is_float():
            # pandas promotes nullable integer IDs to floats. Avoid a trailing ".0".
            expr = expr.cast(pl.Int64, strict=False)
        ids.append(expr.cast(pl.String).alias(name))
    return df.with_columns(ids) if ids else df
