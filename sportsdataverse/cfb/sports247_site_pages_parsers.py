"""Parser for the generated ``sports247_site_pages`` wrappers (247sports.com
front-end page models).

Every ``247sports.com/*.json`` route resolves to one of two JSON shapes — a
single flat object (the detail routes: ``Institution/{key}``, ``Player/{key}``,
``Coach/{key}``, ...) or a bare array of such objects (the list/feed routes:
``Season/{season}/Recruits``, ``Institution``, ``League/{id}/DraftPicks``, ...)
— both handled by :func:`parse_sports247_site_page`. Three captured gotchas are
baked in:

* **String-numeric fields.** The page models serialize numeric measures as JSON
  *strings* (``"Latitude": "0.000000"``, ``"CompositeRating": "0.9421"``,
  ``"OverallRank": "12"``). Each ``Utf8`` column is trial-cast to ``Int64`` then
  ``Float64`` and the cast is kept only when it introduces **no new nulls** (every
  non-null original value parsed) — so genuine strings (``Name``, ``Height="6-5"``,
  ``Rankable="True"``) stay ``Utf8`` while true numerics land as real dtypes.
* **Bare-integer foreign keys.** Nested entities are *not* inlined — they arrive
  as bare integer FK columns (``"Location": 32605`` -> traverse via
  ``/Institution/{Location}/Location.json``). The parser **surfaces** the FK
  columns (Int64 from ``json_normalize``); it does not traverse them (no graph
  resolver — walk each FK through its own ``.json`` sub-route yourself).
* **Inlined object stubs.** The few routes that *do* embed a sub-object
  (``Recruit.Player``, ``Player.Hometown``, ``TimelineEvent.Author``) flatten
  under ``json_normalize(sep="_")`` to ``player_*`` / ``hometown_*`` / ``author_*``
  leaf columns.

Package parser contract throughout: polars by default, pandas via
``return_as_pandas=True``, zero-row frame on empty / malformed payloads,
snake-cased columns via :func:`sportsdataverse.dl_utils.underscore`.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Union

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas, _zero_padded
from sportsdataverse._parser_common import _json_normalize
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _data_only

__all__ = ["parse_sports247_site_page"]


def _extract_rows(raw: Any) -> List[Dict[str, Any]]:
    """Normalize any site-page payload to a list of row dicts.

    ``list`` -> as-is; a single ``dict`` (the detail routes) -> ``[raw]``;
    anything else (``None`` / scalar / str) -> ``[]``.
    """
    if isinstance(raw, list):
        return [r for r in raw if isinstance(r, dict) and r]
    if isinstance(raw, dict):
        return [raw] if raw else []
    return []


#: Column-name endings that are labels, not quantities: jersey, color and postal code stay text.
_TEXT_SUFFIXES = ("jersey", "color", "postal_code")


def _cast_numeric_strings(df: pl.DataFrame) -> pl.DataFrame:
    """Cast string-numeric columns to Int64/Float64 when lossless.

    For each ``Utf8`` column, trial ``Int64`` then ``Float64``; keep the cast
    only when it adds no new nulls (every non-null original value parsed) and
    no value is zero-padded (``"000000"`` is not 0). Jersey, color and postal
    code columns stay text whatever they hold, and a (0, 0) latitude / longitude
    pair (247's no-location sentinel) becomes null (B-M18). A label column 247 ships as a
    JSON number (``"Jersey": 7``) becomes text too, from the integer (``"7"``, never
    ``"7.0"``), so its dtype never depends on the payload. FK/PK columns already arrive
    Int64 from ``json_normalize`` and are untouched.
    """
    casts: List[pl.Expr] = []
    for col, dtype in df.schema.items():
        if col.endswith(_TEXT_SUFFIXES):
            if dtype != pl.Utf8:
                whole = dtype.is_float() and bool((df[col].drop_nulls() % 1 == 0).all())
                source = pl.col(col).cast(pl.Int64) if whole else pl.col(col)
                casts.append(source.cast(pl.Utf8).alias(col))
            continue
        if dtype != pl.Utf8:
            continue
        s = df[col]
        non_null = s.len() - s.null_count()
        if non_null == 0 or _zero_padded(s):
            continue  # all-null: nothing to widen; zero-padded: a cast would lose the zeros
        for target in (pl.Int64, pl.Float64):
            trial = s.cast(target, strict=False)
            if trial.null_count() == s.null_count():  # no NEW nulls introduced
                casts.append(pl.col(col).cast(target, strict=False))
                break
    out = df.with_columns(casts) if casts else df
    # 247 writes "0.000000" for a location it does not know: null a pair that is exactly (0, 0),
    # which is no campus, but keep a lone 0 (the equator, the Greenwich meridian).
    coords: List[pl.Expr] = []
    for lat in [c for c in out.columns if c.endswith("latitude")]:
        lon = lat[: -len("latitude")] + "longitude"
        if lon in out.columns and out.schema[lat].is_numeric() and out.schema[lon].is_numeric():
            unknown = ((pl.col(lat) == 0) & (pl.col(lon) == 0)).fill_null(False)
            coords += [pl.when(unknown).then(None).otherwise(pl.col(c)).alias(c) for c in (lat, lon)]
    return out.with_columns(coords) if coords else out


@_data_only
def parse_sports247_site_page(
    raw: Optional[Union[Dict[str, Any], List[Dict[str, Any]]]],
    *,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, pd.DataFrame]:
    """Parse any 247sports.com site-page ``*.json`` payload into a tidy frame.

    Flattens the object / array payload with ``pandas.json_normalize(sep="_")``
    (turning inline sub-objects ``Recruit.Player`` / ``Player.Hometown`` /
    ``TimelineEvent.Author`` into ``player_*`` / ``hometown_*`` / ``author_*``
    columns while leaving bare integer FKs as scalar int columns), snake-cases
    the columns, then losslessly casts string-numeric columns to real dtypes.

    Nested entities are surfaced as **bare integer foreign-key columns**, not
    traversed — walk each FK through its own ``.json`` sub-route (e.g. an
    ``Institution`` row's ``location`` FK via ``Institution/{location}/Location.json``).

    Args:
        raw: any site-page payload — a single detail object or an array of them
            (``institution``, ``recruits_season``, ``draft_picks``, ...).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per entity; zero-row frame when the payload is empty or
        malformed.

    Example:
        Quick start::

            from sportsdataverse.cfb import sports247_site_pages_institution
            df = sports247_site_pages_institution(key=24099)
            print(df.shape)

        Traverse a surfaced foreign key (no auto-resolver)::

            from sportsdataverse.cfb import sports247_site_pages_institution_location
            loc = sports247_site_pages_institution_location(key=df["location"][0])

    See Also:
        * `recruitR`_ -- college recruiting data in R (CFBD-backed).

    .. _recruitR: https://github.com/sportsdataverse/recruitR
    """
    rows = _extract_rows(raw)
    if not rows:
        df = pl.DataFrame()
        return _as_pandas(df) if return_as_pandas else df
    flat = _json_normalize(rows, sep="_")
    flat.columns = [underscore(str(c)) for c in flat.columns]
    for c in flat.columns:
        if flat[c].dtype == object:
            # a gap is NaN on pandas 2, None on pandas 3: keep it null, never the string "nan" (R945-4)
            flat[c] = flat[c].map(lambda v: v if v is None or isinstance(v, str) else None if v != v else str(v))
    df = _cast_numeric_strings(pl.from_pandas(flat))
    return _as_pandas(df) if return_as_pandas else df
