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
import re
from typing import Any, Union

import pandas as pd
import polars as pl

from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _error_envelope_code

__all__: list[str] = []

# What ``pl.from_pandas`` raises on a mixed-type object column: pyarrow's ArrowInvalid (ValueError),
# ArrowTypeError (TypeError), ArrowNotImplementedError (NotImplementedError), or a polars error.
_FROM_PANDAS_ERRORS = (TypeError, ValueError, NotImplementedError, pl.exceptions.PolarsError)


def _snake_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename ``df``'s columns in place to snake_case, dots to underscores, and return it."""
    df.columns = [underscore(c).replace(".", "_") for c in df.columns]
    return df


def _empty_frame(return_as_pandas: bool = False) -> Union[pl.DataFrame, pd.DataFrame]:
    """Return an appropriately-typed empty frame."""
    df = pd.DataFrame()
    return df if return_as_pandas else pl.DataFrame()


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
    pdf = pd.json_normalize(rows, sep="_")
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
                col = col.map(lambda v: v if v is None or (isinstance(v, float) and v != v) else str(v))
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
