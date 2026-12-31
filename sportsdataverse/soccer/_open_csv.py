"""Read an open soccer CSV into fixed column types (shared by the open-dataset loaders)."""

from __future__ import annotations

import io
import warnings

import polars as pl

from sportsdataverse.errors import AssetFetchError, SchemaDriftWarning

__all__: list[str] = []

_BOOL = {"TRUE": True, "FALSE": False}


def _typed_csv(body: bytes, url: str, schema: dict[str, pl.DataType], loader: str, null: str = "") -> pl.DataFrame:
    """``body`` as the columns of ``schema``, in that order.

    Every column is read as text first, so nothing passes through a guessed type. An empty cell, or one that
    holds ``null``, is missing. A column with a value its type can't hold stays text, with a
    ``SchemaDriftWarning`` at the loader's caller (``loader`` must be two calls above this one).
    """
    try:
        raw = pl.read_csv(io.BytesIO(body), infer_schema=False)
    except pl.exceptions.PolarsError as exc:
        raise AssetFetchError(f"{url}: the body is not a readable CSV ({type(exc).__name__}: {exc})") from exc
    missing = [c for c in schema if c not in raw.columns]
    if missing:
        raise AssetFetchError(f"{url}: the file has no column {missing}")
    if raw.is_empty():  # every one of these files has rows; a header alone is a broken publish, not an answer
        raise AssetFetchError(f"{url}: the CSV has a header and no rows")
    out, refused = {}, []
    for name, dtype in schema.items():
        text = raw[name].str.strip_chars().replace(sorted({"", null}), None)
        try:
            if dtype == pl.Date:
                out[name] = text.str.to_date("%Y-%m-%d", strict=True, exact=True)
            elif isinstance(dtype, pl.Datetime):  # an ISO instant ending in Z
                out[name] = text.str.to_datetime("%Y-%m-%dT%H:%M:%SZ", strict=True, exact=True).dt.replace_time_zone(
                    "UTC"
                )
            elif dtype == pl.Boolean:
                out[name] = text.replace_strict(_BOOL, return_dtype=pl.Boolean)
            else:
                out[name] = text.cast(dtype, strict=True)
        except pl.exceptions.PolarsError:
            out[name] = text
            refused.append(name)
    if refused:
        warnings.warn(
            f"{loader}: columns {refused} hold values of another type; kept as text", SchemaDriftWarning, stacklevel=4
        )
    return pl.DataFrame(out)
