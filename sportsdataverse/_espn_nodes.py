"""Small readers for ESPN JSON, shared by the per-sport ESPN parser modules.

A malformed or absent node reads as empty (``{}``, ``[]`` or None) and never raises, which is how those parsers keep
their contract: a zero-row frame with the documented columns for a payload that is not one.
"""

from __future__ import annotations

import re
import warnings
from typing import Any

import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids


def _dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _dicts(value: Any) -> list[dict]:
    return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []


def _int(value: Any) -> int | None:
    """An integer from a JSON number or a digit string (``"-"``, a placeholder's ``"-3"``, None -> None)."""
    if isinstance(value, bool):
        return None
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, int):
        return value
    return int(value) if isinstance(value, str) and value.isdecimal() else None


def _number(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _bool(value: Any) -> bool | None:
    return value if isinstance(value, bool) else None


def _text(value: Any) -> str | None:
    """A non-blank string, else None (ESPN writes a missing label as ``""``)."""
    return value.strip() or None if isinstance(value, str) else None


def _ref_part(node: Any, segment: str) -> str | None:
    """The path part after ``/<segment>/`` in a Core v2 ``{"$ref": url}`` link, kept whole (``"189-2026"``)."""
    ref = _dict(node).get("$ref")
    m = re.search(rf"/{segment}/([^/?]+)", ref) if isinstance(ref, str) else None
    return m.group(1) if m else None


def _ref_int(node: Any, segment: str) -> int | None:
    return _int(_ref_part(node, segment))


def _frame(rows: list[dict[str, Any]], schema: dict[str, Any], return_as_pandas: bool) -> Any:
    df = pl.DataFrame(rows, schema=schema, strict=False)
    return _pandas_ids(df) if return_as_pandas else df


def _page(envelope: dict, returned: int, what: str) -> dict[str, Any]:
    """The page envelope's ``count`` / ``page_count``, warning when later pages hold more."""
    pages, index = _int(envelope.get("pageCount")), _int(envelope.get("pageIndex"))
    if returned and pages is not None and index is not None and index < pages:
        warnings.warn(
            f"ESPN returned page {index} of {pages} ({returned} of {envelope.get('count', '?')} {what}); "
            "pass params={'page': n} to fetch the rest",
            UserWarning,
            stacklevel=3,
        )
    return {"count": _int(envelope.get("count")), "page_count": pages}
