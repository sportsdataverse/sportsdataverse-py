"""Parser for the generated ``espn_content`` wrappers (content.core.api.espn.com/v1).

Every route answers the same envelope: a ``headlines`` list plus scalar siblings
(``resultsOffset``, ``resultsLimit``, ``resultsCount``). Rows come from
``headlines`` -- the single-story route returns a one-element list, so it parses
to exactly one row with no special case. Nested ``categories``, ``images`` and
``keywords`` are JSON-encoded cells: their shape varies per story and flattening
them would make the column set depend on which headlines came back. The
fixed-key ``links`` object flattens to ``links_api_self_href``-style columns, the
same treatment the Sleeper parser gives a page object's fixed-key children.

The envelope's other list, ``breakingNews``, is **not** read. It is empty on every captured
route and fills only while a story is breaking, so a body carrying
``{"headlines": [], "breakingNews": [...]}`` parses to zero rows; read it with
``return_parsed=False`` if you need it.

Follows the package-wide parser contract: polars by default, pandas via
``return_as_pandas=True``, a zero-row frame (never an exception) on an empty or
malformed payload, snake_cased columns, ids ``Int64`` like every ESPN id (task 5.2, B-GB-10): a story's
``id`` is the article id ``parse_news`` emits, so the two join. ``now_id`` (``"1-49778940"``) and ``*_code``
are not integers and stay ``Utf8``.
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Union

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _cast_ids_int64, _pandas_ids
from sportsdataverse._parser_common import _json_normalize
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _data_only

__all__ = ["parse_espn_content"]

_ID = re.compile(r"(^|_)(id|code)$")
#: Id-like columns whose values are text: ESPN's content id ``"1-49778940"`` and the ``*_code`` columns.
_TEXT_ID = re.compile(r"^now_id$|(^|_)code$")


def _as_rows(raw: Any) -> List[Dict[str, Any]]:
    if isinstance(raw, list):
        return [r for r in raw if isinstance(r, dict)]
    if not isinstance(raw, dict):
        return []
    headlines = raw.get("headlines")
    if isinstance(headlines, list):
        return [h for h in headlines if isinstance(h, dict)]
    return [raw] if raw else []


def _encode(value: Any) -> Any:
    return json.dumps(value, default=str) if isinstance(value, (list, dict)) else value


def _to_frame(rows: List[Dict[str, Any]]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame()
    pdf = _json_normalize(rows, sep="_")
    pdf.columns = [underscore(str(c)) for c in pdf.columns]
    # Two source shapes make ``pl.from_pandas`` raise, and this parser promises a frame:
    # two keys that snake_case to one name (``pdf[name]`` would be a DataFrame), and one key
    # the source typed inconsistently across records. A missing key is NOT a second type --
    # json_normalize fills it with NaN, and counting that would restringify every boolean
    # column absent from one record.
    if pdf.columns.duplicated().any():
        pdf = pdf.loc[:, ~pdf.columns.duplicated()]
    for name in pdf.columns:
        col = pdf[name]
        if col.dtype == object:
            col = col.map(_encode)
            present = col[col.notna()]
            if present.map(type).nunique() > 1:
                col = col.map(lambda v: v if v is None or (isinstance(v, float) and v != v) else str(v))
            pdf[name] = col
    df = pl.from_pandas(pdf)
    text = []
    for name, dtype in df.schema.items():
        if not _TEXT_ID.search(name) or dtype == pl.String:
            continue
        expr = pl.col(name)
        if dtype.is_float():
            expr = expr.cast(pl.Int64, strict=False)
        text.append(expr.cast(pl.String).alias(name))
    df = df.with_columns(text) if text else df
    return _cast_ids_int64(df, [c for c in df.columns if _ID.search(c) and not _TEXT_ID.search(c)])


@_data_only
def parse_espn_content(
    raw: Union[Dict[str, Any], List[Any], None],
    *,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, pd.DataFrame]:
    """Parse an ESPN content.core v1 body into a tidy headlines frame.

    Args:
        raw: a decoded content.core body -- the ``{"headlines": [...], ...}``
            envelope every route returns.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per headline, snake_cased, with ``id`` / ``*_id`` columns
        ``Int64`` (``now_id`` and ``*_code`` stay ``Utf8``) and nested
        ``categories`` / ``images`` / ``keywords`` JSON-encoded. A zero-row frame when the payload is ``None``, empty or
        malformed.

    Example:
        Quick start::

            from sportsdataverse.providers.espn_content import espn_content_league_news

            df = espn_content_league_news(sport_slug="football", league_slug="nfl", limit="5")
            print(df.shape)

        Pipeline next step (one line)::

            df.select("id", "headline", "published")

    See Also:
        * `ESPN content.core endpoints`_ -- the captured route reference.

    .. _ESPN content.core endpoints: https://content.core.api.espn.com/v1/sports/news
    """
    df = _to_frame(_as_rows(raw))
    return _pandas_ids(df) if return_as_pandas else df
