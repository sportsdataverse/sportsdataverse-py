"""Parser for the generated ``thesportsdb`` wrappers (TheSportsDB API v1).

Every route answers a **single-key envelope** whose key names the resource and
varies by route -- ``sports``, ``leagues``, ``teams``, ``events``, ``table``, and
inconsistently ``player`` (``/lookup_all_players.php``, ``/searchplayers.php``)
versus ``players`` (``/lookupplayer.php``). Rows are that one list. A lookup with
no results answers the key with ``null`` rather than ``[]``, which is a zero-row
frame, not an error.

Follows the package-wide parser contract: polars by default, pandas via
``return_as_pandas=True``, a zero-row frame (never an exception) on an empty or
malformed payload, snake_cased columns, ids pinned to ``Utf8``.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Union

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._parser_common import _normalize_rows
from sportsdataverse.errors import _data_only

__all__ = ["parse_thesportsdb"]

# TheSportsDB prefixes its identifiers rather than suffixing them -- ``idTeam`` / ``idLeague``
# / ``idEvent`` snake_case to ``id_team`` / ``id_league`` / ``id_event``, which a trailing-only
# pattern misses. Measured across every committed fixture of all six wave-2 families: this
# form pins ~30 TheSportsDB columns and matches nothing in any sibling family. They arrive
# quoted today, so the pin is a no-op until the day the API drops the quotes.
_ID = re.compile(r"(^|_)(id|code)(_|$)")


def _as_rows(raw: Any) -> List[Dict[str, Any]]:
    """Rows from the single-key envelope; ``[]`` for anything unusable."""
    if isinstance(raw, list):
        return [r for r in raw if isinstance(r, dict)]
    if not isinstance(raw, dict) or not raw:
        return []
    # Lists win over dicts regardless of key order, so an envelope that ever grows a scalar
    # sibling object cannot shadow the resource list behind it -- the same failure the Kalshi
    # family's ordered key list exists to prevent.
    for value in raw.values():
        if isinstance(value, list):
            return [r for r in value if isinstance(r, dict)]
    for value in raw.values():
        if isinstance(value, dict):
            return [value]
    # Every value was a scalar or null (``{"teams": null}``): nothing to tabulate.
    return []


def _to_frame(rows: List[Dict[str, Any]]) -> pl.DataFrame:
    return _normalize_rows(rows, text_ids=_ID)


@_data_only
def parse_thesportsdb(
    raw: Union[Dict[str, Any], List[Any], None],
    *,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, pd.DataFrame]:
    """Parse any TheSportsDB v1 body into a tidy frame.

    Args:
        raw: a decoded TheSportsDB body -- the single-key envelope every route
            returns (see the module docstring for the key-per-route list).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per record in the envelope's list, snake_cased, with ``id`` /
        ``*_id`` columns pinned to ``Utf8`` and nested lists JSON-encoded. A
        zero-row frame when the payload is ``None``, empty, malformed, or the
        envelope key is ``null`` (a no-results lookup).

    Example:
        Quick start::

            from sportsdataverse.providers.thesportsdb import thesportsdb_league_teams

            df = thesportsdb_league_teams(league_name="English Premier League")
            print(df.shape)

        Pipeline next step (one line)::

            df.select("id_team", "str_team", "str_stadium")

    See Also:
        * `TheSportsDB API docs`_ -- the route reference this family wraps.

    .. _TheSportsDB API docs: https://www.thesportsdb.com/free_sports_api
    """
    df = _to_frame(_as_rows(raw))
    return _as_pandas(df) if return_as_pandas else df
