"""Parsers for the PFF Premium Stats (``premium.pff.com/api/v1``) response envelopes.

Every PFF response is a single-key envelope whose key is the report slug:

* **facet reports** -> ``{report_slug: [rows]}`` (a leaderboard) -> one tidy frame,
* **matrix reports** -> ``{receiving_coverage_stats: {defenders, receivers, versus}}`` ->
  a dict of three sub-frames (never inlined into one flat table),
* **player-detail reports** -> ``{report_slug: {subject, week_totals, weeks}}`` -> the
  per-week long frame (:func:`parse_pff_player_detail`),
* **meta singletons** -> ``{leagues|games|players|...: [rows]}``; the ``teams`` payload is
  multi-key (``{franchise_groups, games, teams}``) -> a dict of frames.

Contract (shared with every other sdv-py parser): polars by default, pandas via
``return_as_pandas=True``; empty / malformed payloads return a zero-row frame rather than
raising; columns are snake-cased via :func:`sportsdataverse.dl_utils.underscore`.

**ID / dtype discipline:** ``player_id`` / ``franchise_id`` / ``league_id`` / ``game_id`` are
integers (``Int64``) and are cast as such; ``jersey_number`` is a zero-padded string and is
kept ``Utf8`` (``"09"`` must not collapse to ``9``). List/dict-valued cells are JSON-stringified
so polars accepts a uniform schema.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _object_rows, _warn_schema_drift

if TYPE_CHECKING:  # pragma: no cover -- annotation-only import
    import pandas as pd

__all__ = ["parse_pff_report", "parse_pff_player_detail", "parse_pff_matrix", "parse_pff_v2_table"]

_MATRIX_KEYS = {"defenders", "receivers", "versus"}

# The Developer API (api.pff.com) may add a ``restricted`` block (columns withheld by the
# caller's entitlement) BESIDE the report envelope. It is metadata, not a table: every
# single-envelope rule below must look past it or the report comes back as a dict/empty.
_META_KEYS = {"restricted"}

# /v2 tables: row key -> the key holding that table's self-described columns
_V2_TABLES = {"rows": "columns", "teamTotals": "totalsColumns"}
_V2_DTYPES = {"integer": pl.Int64, "number": pl.Float64, "boolean": pl.Boolean, "string": pl.Utf8}


def _envelope(raw: dict) -> dict:
    """``raw`` without the non-table metadata keys (``restricted``)."""
    return {k: v for k, v in raw.items() if k not in _META_KEYS}


# columns that are integer join keys / ids and must be kept Int64 (never float, never str)
_ID_COLS = (
    "player_id",
    "franchise_id",
    "league_id",
    "season_id",
    "game_id",
    "away_franchise_id",
    "home_franchise_id",
    "player_franchise_id",
    "coverage_player_id",
    "defender_player_id",
    "receiver_player_id",
    "stadium_id",
    "id",
)


def _scalarize(value: Any) -> Any:
    """JSON-stringify a list/dict cell; pass scalars through unchanged."""
    return json.dumps(value, default=str, sort_keys=True) if isinstance(value, (list, dict)) else value


def _frame(rows: Any) -> pl.DataFrame:
    """Build a tidy polars frame from a list of row dicts (or scalars).

    Applies the id/jersey dtype discipline and snake-cases columns. Returns a zero-row
    frame for an empty / falsy ``rows``.
    """
    if not rows:
        return pl.DataFrame()
    if not isinstance(rows, list):
        return pl.DataFrame()
    if not isinstance(rows[0], dict):
        # a list of scalars (e.g. player seasons -> [2025, 2024, ...])
        return pl.DataFrame({"value": [_scalarize(r) for r in rows]})
    norm = [{k: _scalarize(v) for k, v in row.items()} for row in rows]
    df = pl.DataFrame(norm, infer_schema_length=None)
    df = df.rename({c: underscore(c) for c in df.columns})
    casts = [
        pl.col(idc).cast(pl.Int64, strict=False) for idc in _ID_COLS if idc in df.columns and df.schema[idc] != pl.Utf8
    ]
    if "jersey_number" in df.columns:
        casts.append(pl.col("jersey_number").cast(pl.Utf8))
    if casts:
        df = df.with_columns(casts)
    return df


def _maybe_pandas(df: pl.DataFrame, return_as_pandas: bool) -> Union[pl.DataFrame, "pd.DataFrame"]:
    return _as_pandas(df) if return_as_pandas else df


def _report_value(
    key: str, val: Any, return_as_pandas: bool
) -> Union[pl.DataFrame, "pd.DataFrame", Dict[str, Union[pl.DataFrame, "pd.DataFrame"]]]:
    """One report envelope value ``raw[key]`` -> frame(s); shared by the explicit-``report`` and
    the single-key paths of :func:`parse_pff_report` so both parse every body shape alike."""
    if isinstance(val, dict) and _MATRIX_KEYS <= set(val):
        return parse_pff_matrix({key: val}, return_as_pandas=return_as_pandas)
    if isinstance(val, list):
        return _maybe_pandas(_frame(val), return_as_pandas)
    if isinstance(val, dict) and isinstance(val.get("directions"), list):
        # player rushing direction: {player_id, directions: [rows]} -> one row per direction
        return _maybe_pandas(_frame(val["directions"]), return_as_pandas)
    if isinstance(val, dict) and isinstance(val.get("snap_counts"), dict):
        # player snaps summary: {season, snap_counts: {type: n}} -> one row, flattened to the
        # ``snap_counts_<type>`` columns every report row carries
        row = {k: v for k, v in val.items() if k != "snap_counts"}
        row.update({f"snap_counts_{k}": v for k, v in val["snap_counts"].items()})
        return _maybe_pandas(_frame([row]), return_as_pandas)
    # anything else (absent key, a player-detail envelope routed to the generic parser) ->
    # zero-row frame; use parse_pff_player_detail for those.
    return _maybe_pandas(pl.DataFrame(), return_as_pandas)


def parse_pff_report(
    raw: dict,
    report: Optional[str] = None,
    *,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame", dict]:
    """Parse a PFF facet / matrix / singleton response envelope into tidy frame(s).

    Args:
        raw: Raw JSON response dict from premium.pff.com. Malformed / empty payloads
            return a zero-row frame rather than raising.
        report: Envelope key to select. When ``None`` and the payload has exactly one
            top-level key, that key is unwrapped automatically; when the single value is a
            matrix object, the three sub-frames are returned; when the payload is multi-key
            (``teams``), a ``dict`` of frames over every list-valued key is returned.
        return_as_pandas: Return pandas frame(s) instead of polars. Defaults to ``False``.

    Returns:
        * ``pl.DataFrame`` (or pandas) for a single flat report, and for the two single-object
          bodies: player rushing direction (one row per direction) and player snaps summary
          (one row, ``snap_counts`` flattened to ``snap_counts_<type>``),
        * ``dict[str, pl.DataFrame]`` for matrix reports and multi-key singletons,
        * a zero-row frame on empty / malformed input.

    Example:
        Quick start::

            import json
            from sportsdataverse.nfl.pff_parsers import parse_pff_report

            raw = json.load(open("passing_summary.json"))
            df = parse_pff_report(raw)
            print(df.select(["player_id", "grades_offense"]).head())

        Multi-key singleton (teams)::

            frames = parse_pff_report(json.load(open("teams.json")))
            teams = frames["teams"]

        See Also:
            * `nflfastR`_ -- NFL play-by-play + EPA/WPA context for the grades
            * `nflverse`_ -- NFL data ecosystem

        .. _nflfastR: https://www.nflfastr.com
        .. _nflverse: https://nflverse.nflverse.com
    """
    if not isinstance(raw, dict) or not raw:
        return _maybe_pandas(pl.DataFrame(), return_as_pandas)
    raw = _envelope(raw)

    if report is not None:
        return _report_value(report, raw.get(report), return_as_pandas)
    keys = list(raw.keys())
    if len(keys) == 1:
        return _report_value(keys[0], raw[keys[0]], return_as_pandas)

    # multi-key singleton (teams -> {franchise_groups, games, teams})
    out = {k: _maybe_pandas(_frame(v), return_as_pandas) for k, v in raw.items() if isinstance(v, list)}
    if not out:
        return _maybe_pandas(pl.DataFrame(), return_as_pandas)
    return out


def parse_pff_matrix(
    raw: dict,
    report: Optional[str] = None,
    *,
    return_as_pandas: bool = False,
) -> Dict[str, Union[pl.DataFrame, "pd.DataFrame"]]:
    """Parse a PFF coverage-matrix report into its three sub-frames.

    The ``receiving_coverage_stats`` report (from ``/defense/coverage_matchup`` and
    ``/receiving/coverage``) is a ``defenders`` x ``receivers`` coverage grid plus a ``versus``
    long form. It is surfaced as-is -- three sub-frames -- never collapsed into one table.

    Args:
        raw: Raw JSON response dict (single matrix-key envelope).
        report: Envelope key to select; auto-detected when ``None``.
        return_as_pandas: Return pandas frames instead of polars.

    Returns:
        ``{"defenders": frame, "receivers": frame, "versus": frame}`` (each possibly zero-row).

    Example:
        Quick start::

            from sportsdataverse.nfl.pff_parsers import parse_pff_matrix

            out = parse_pff_matrix(json.load(open("coverage_matrix.json")))
            print(out["versus"].columns)
    """
    obj: Dict[str, Any] = {}
    if isinstance(raw, dict) and raw:
        if report is not None and isinstance(raw.get(report), dict):
            obj = raw[report]
        else:
            for val in raw.values():
                if isinstance(val, dict) and _MATRIX_KEYS <= set(val):
                    obj = val
                    break
    return {
        name: _maybe_pandas(_frame(obj.get(name) or []), return_as_pandas)
        for name in ("defenders", "receivers", "versus")
    }


def parse_pff_player_detail(
    raw: dict,
    *,
    career: bool = False,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Parse a PFF player-detail envelope into a per-week (or per-season) long frame.

    The envelope is ``{report_slug: {subject, week_totals, weeks}}`` (or ``seasons`` when
    ``career=True``). Each row is flattened: the nested ``game`` object is exploded into
    ``game_*`` columns, and ``player_id`` / ``league_id`` / ``season`` are injected from
    ``subject`` when a row lacks them. ``game_id`` is retained as an integer join key.

    Args:
        raw: Raw JSON response dict from a ``/player/...`` endpoint.
        career: Parse the ``seasons`` rollup instead of per-week rows.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        A tidy polars frame (or pandas), one row per week (or season). Zero-row on empty input.

    Example:
        Quick start::

            from sportsdataverse.nfl.pff_parsers import parse_pff_player_detail

            df = parse_pff_player_detail(json.load(open("player_passing_summary.json")))
            print(df.select(["player_id", "game_id", "grades_offense"]).head())

        See Also:
            * `nflfastR`_ -- NFL play-by-play + EPA/WPA context

        .. _nflfastR: https://www.nflfastr.com
    """
    if not isinstance(raw, dict) or not raw:
        return _maybe_pandas(pl.DataFrame(), return_as_pandas)
    raw = _envelope(raw)
    keys = list(raw.keys())
    obj = raw[keys[0]] if len(keys) == 1 and isinstance(raw[keys[0]], dict) else raw
    if not isinstance(obj, dict):
        return _maybe_pandas(pl.DataFrame(), return_as_pandas)

    subject = obj.get("subject") or {}
    rows = obj.get("seasons") if career else obj.get("weeks")
    if not rows:
        rows = obj.get("week_totals") or obj.get("career") or []
    if isinstance(rows, dict):
        rows = [rows]

    flat: List[dict] = []
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        r = dict(row)
        game = r.pop("game", None)
        if isinstance(game, dict):
            for gk, gv in game.items():
                r[f"game_{gk}"] = gv
        for sk in ("player_id", "league_id", "season"):
            r.setdefault(sk, subject.get(sk))
        flat.append(r)

    return _maybe_pandas(_frame(flat), return_as_pandas)


def parse_pff_v2_table(
    raw: dict,
    table: str = "rows",
    *,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Parse a PFF Developer API ``/v2`` table body into a tidy frame.

    Every ``/v2`` body is ``{...metadata..., columns: [{key, label, type}], rows: [...]}``;
    ``team-rushing-direction`` carries a second table (``teamTotals`` described by
    ``totalsColumns``). The declared column types ARE the schema: integer -> ``Int64``
    (so ``player_id`` / ``team_id`` / ``franchise_id`` stay integer join keys), number ->
    ``Float64``, boolean -> ``Boolean``, string -> ``Utf8``. Keys are snake-cased
    (``epaPerPlayRank`` -> ``epa_per_play_rank``). Metadata beside the table (``team``,
    ``sos``, ``qualification``, ``updatedAt``, the echoed week span) is not a column --
    read it from the raw body (``return_parsed=False``).

    Args:
        raw: Raw JSON body from an ``https://api.pff.com/v2/...`` endpoint.
        table: Which table to return: ``"rows"`` (default) or ``"teamTotals"``.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per table row, columns in PFF's declared order. An empty or malformed body
        returns a zero-row frame that still carries the declared columns and dtypes.

    Example:
        Quick start::

            from sportsdataverse.nfl.pff_api import pff_api_team_stats

            df = pff_api_team_stats(league="nfl", season=2024, category="offense-passing")
            print(df.sort("epa_per_play_rank").head())

        Parse a raw body yourself::

            from sportsdataverse.nfl.pff_parsers import parse_pff_v2_table

            raw = pff_api_team_stats(league="nfl", season=2024, return_parsed=False)
            print(raw["updatedAt"], parse_pff_v2_table(raw).shape)

        See Also:
            * `PFF Developer API`_ -- the ``/v2`` table contract
            * `nflverse`_ -- NFL data ecosystem

        .. _PFF Developer API: https://developer.pff.com
        .. _nflverse: https://nflverse.nflverse.com
    """
    body = raw if isinstance(raw, dict) else {}
    columns = _V2_TABLES.get(table, f"{table}Columns")
    declared = _object_rows(body.get(columns), f"parse_pff_v2_table: {columns}")
    if declared is None:
        return _maybe_pandas(pl.DataFrame(), return_as_pandas)
    if any(not isinstance(c.get("key"), str) or not c["key"] for c in declared):
        _warn_schema_drift(f"parse_pff_v2_table: {columns}[].key", TypeError("expected a nonempty string"))
        return _maybe_pandas(pl.DataFrame(), return_as_pandas)
    schema = {underscore(c["key"]): _V2_DTYPES.get(str(c.get("type")), pl.Utf8) for c in declared}
    # ids are join keys: Int64 whatever the declaration says (an empty answer declares them string)
    schema = {c: (pl.Int64 if c == "id" or c.endswith("_id") else t) for c, t in schema.items()}
    rows = [r for r in _object_rows(body.get(table), f"parse_pff_v2_table: {table}") or [] if r]
    if not rows:
        # PFF declares an all-null column -- and EVERY column of an empty answer -- "string": that
        # carries no type, so it is Null (which unions with any week's real dtype)
        return _maybe_pandas(
            pl.DataFrame(schema={c: (pl.Null if t == pl.Utf8 else t) for c, t in schema.items()}), return_as_pandas
        )
    df = pl.DataFrame([{k: _scalarize(v) for k, v in r.items()} for r in rows], infer_schema_length=None)
    df = df.rename({c: underscore(c) for c in df.columns})
    for c, t in schema.items():
        if c not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=pl.Null if t == pl.Utf8 else t).alias(c))
        elif t == pl.Utf8 and df[c].null_count() == df.height:
            df = df.with_columns(pl.col(c).cast(pl.Null))
        else:
            try:
                df = df.with_columns(pl.col(c).cast(t, strict=False))
            except pl.exceptions.InvalidOperationError:
                pass  # e.g. text in a boolean-declared column: keep the inferred dtype, never raise
    return _maybe_pandas(df.select([*schema, *(c for c in df.columns if c not in schema)]), return_as_pandas)
