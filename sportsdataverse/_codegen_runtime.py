"""Runtime helpers for codegen-emitted wrappers (HTTP + value coercion).

Hand-written and stable; generated modules import ``_get`` / ``_csv`` from here so
the ~1,000 generated functions share one tested HTTP path instead of inlining it.
"""

from __future__ import annotations

import functools
import inspect
import io
import json
import logging
import numbers
import re
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal, TypeVar, cast, overload
from collections.abc import Callable, Iterator
from urllib.parse import quote, urlsplit

import polars as pl

from sportsdataverse.dl_utils import download
from sportsdataverse.errors import (
    AssetFetchError,
    NoDataError,
    SchemaDriftWarning,
    _error_envelope_code,
    _redact_secrets,
    _string_route,
)
from sportsdataverse.errors import SeasonNotFoundError  # noqa: F401  (re-export for generated loaders)

if TYPE_CHECKING:
    import pandas as pd

logger = logging.getLogger(__name__)

# Release / raw-data hosts for the generated dataset loaders.
_SDV_RELEASES = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
_RAW_DATA = "https://raw.githubusercontent.com/sportsdataverse/"

#: The browser User-Agent the runtimes send to hosts that reject a bare client (one copy, A-L59).
#: ``realgm`` and ``nba_salary_draft`` send a different string (``Chrome/124.0.0.0``) and keep their own.
_CHROME_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)


def _is_missing(v: Any) -> bool:
    """Whether a pandas cell is a missing value: ``None``, a float NaN, ``pd.NA`` or ``pd.NaT``."""
    return v is None or (isinstance(v, float) and v != v) or type(v).__name__ in ("NAType", "NaTType")


def _str_or_null(v: object) -> str | None:
    """``str(v)`` for an object cell a parser stringifies, but a missing value stays null.

    ``str(NaN)`` is ``"nan"``: pandas fills a missing JSON key with NaN in an object column (pandas 2.3, the
    Python 3.10 floor), and a stringified ``"nan"`` makes :func:`_cast_ids_int64` refuse the whole id column.
    """
    return None if _is_missing(v) else str(v)


def _page_of(rows: Any) -> str:
    """``"game_id 5: "`` for the rows of one game: Python shows a repeated warning text once, so a loop needs the id.

    Rows of several games (a schedule) are ``""``: the first game's id would name the wrong one.
    """
    if not (isinstance(rows, (list, tuple)) and rows and all(isinstance(r, dict) for r in rows)):
        return ""
    for key in ("match_id", "game_id", "game_cms_id"):
        value = rows[0].get(key)
        if isinstance(value, (int, str)) and all(r.get(key) == value for r in rows):
            return f"{key} {value}: "
    return ""


def _from_rows(rows: list[Any]) -> pl.DataFrame:
    """Rows of a feed -> a frame with every row kept, for a table whose columns are all plain values.

    polars refuses a list among plain values (and an object among numbers nulls the numbers), so one odd value would
    cost the whole table. A list or object is null instead, with a warning. Rows that still cannot be read are an
    empty frame, also with a warning.

    Args:
        rows: row dicts, not necessarily with the same keys.

    Returns:
        One row per dict.
    """
    try:
        odd = sorted({k for r in rows for k, v in r.items() if isinstance(v, (list, dict))})
        if odd:
            rows = [{k: None if isinstance(v, (list, dict)) else v for k, v in r.items()} for r in rows]
        df = pl.from_dicts(rows, infer_schema_length=None, strict=False)
        problem = f"a list or object in {odd}, where a plain value belongs, is null" if odd else ""
    except Exception as exc:  # noqa: BLE001 -- a malformed body parses to nothing, never raises
        df, problem = pl.DataFrame(), f"the rows could not be read, so the table is empty ({type(exc).__name__})"
    if problem:  # outside the try, so a warning turned into an error is not swallowed
        warnings.warn(f"{_page_of(rows)}{problem}", stacklevel=3)
    return df


def _cast_ids_int64(df: pl.DataFrame, cols: list[str], dtype: Any = pl.Int64) -> pl.DataFrame:
    """Canonicalize id columns to ``Int64`` (or ``dtype``) at the loader boundary.

    Producers have shipped the same ESPN id as ``String``, ``Int32`` and ``Int64``
    across releases (CFB ``team_id`` was String on the summaries/ratings family and
    Int64 on the box/pbp/adv family). Joining across two such datasets matches
    **nothing** -- silently, with no error and a structurally valid frame -- so the
    dtype is pinned once here rather than left to every caller.

    Conservative by construction: a column is only converted when every non-null
    value survives the cast. A String column holding a genuinely non-numeric id, or
    one with leading zeros that would change meaning, is left exactly as-is rather
    than corrupted or nulled. Float-origin ids go straight to Int64 rather than
    through a string (which would yield ``"123.0"``), and only when every value is
    integral. Surrounding whitespace in a String id is stripped first and an empty one is null. An empty frame
    is cast too (A-L55), so a result with no rows joins like one with rows.

    Args:
        df: frame to normalize (may be empty).
        cols: id column names to canonicalize; missing ones are ignored.
        dtype: the integer dtype to cast to (:func:`_cast_ids_int32` passes ``Int32``). A
            value that does not fit is a new null, so the column is refused, not truncated.

    Returns:
        The frame with each named column cast to ``dtype`` where safe.
    """
    for col in cols:
        if col not in df.columns or df.schema[col] == dtype:
            continue
        src = df[col]
        if src.dtype == pl.String:
            # "" is a feed's "no id" (HockeyTech's FloCoreEventId on every scorebar row): null, not a refusal
            src = src.str.strip_chars()
            src = src.set(src == "", None)
        cast = src.cast(dtype, strict=False)
        # Refuse if the cast would invent nulls -- a value did not survive, so the
        # column is not really an integer id.
        if cast.null_count() != src.null_count():
            continue
        # One integer type to another is lossless once no new null appeared (an Int64 id
        # too large for Int32 is a new null, refused above). For every other
        # source dtype require an exact round-trip, because "no new nulls" is
        # necessary but NOT sufficient: "007" casts cleanly to 7 and 1.5 truncates
        # to 1, both silently changing the id. Zero-padded and fractional values
        # must keep their original column untouched.
        if not src.dtype.is_integer() and not cast.cast(src.dtype).equals(src):
            continue
        df = df.with_columns(cast.alias(col))
    return df


def _cast_ids_int32(df: pl.DataFrame, cols: list[str]) -> pl.DataFrame:
    """:func:`_cast_ids_int64` to ``Int32``: a String id whose release family ships it as ``Int32`` elsewhere.

    ESPN basketball ``game_rosters.game_id`` and ``rosters.athlete_id`` are String while the pbp, box, schedule
    and shots releases carry the same ids as Int32; a String key cannot join an Int32 one at all (``SchemaError``).
    The same lossless-or-refused rules apply.

    Args:
        df: frame to normalize (may be empty).
        cols: id column names to cast; missing ones are ignored.

    Returns:
        The frame with each named column cast to ``Int32`` where safe.
    """
    return _cast_ids_int64(df, cols, pl.Int32)


def _alias_columns(df: pl.DataFrame, aliases: dict[str, str]) -> pl.DataFrame:
    """Emit both names of a renamed column so a release can rename it without breaking callers.

    ``aliases`` maps each new (canonical) name to its deprecated old name. Whichever of the pair the
    release ships, the other is added as a copy, so the frame always carries both and a caller on either
    name keeps working for the one-release deprecation window. Column order is deterministic: every other
    column, then the new names, then the old ones.

    Args:
        df: frame read from a release asset (may be empty).
        aliases: ``{new_name: old_name}``.

    Returns:
        The frame with both names of every pair the release carried at least one of.
    """
    have = set(df.columns)
    new_cols = [n for n, o in aliases.items() if n in have or o in have]
    if not new_cols:
        return df
    copies = [
        pl.col(o if o in have else n).alias(n if o in have else o)
        for n, o in aliases.items()
        if (n in have) != (o in have)
    ]
    df = df.with_columns(copies) if copies else df
    pairs = [(n, o) for n, o in aliases.items() if n in new_cols]
    front = [n for n, _ in pairs] + [o for _, o in pairs]
    return df.select([c for c in df.columns if c not in front] + front)


def _with_play_id(df: pl.DataFrame) -> pl.DataFrame:
    """Add ``play_id``, an Int64 copy of the ESPN play ``id``, right after ``id``.

    The ESPN play-by-play frames key a play on ``id``; ``play_id`` is the same value under the name the
    game-story and win-probability frames (and the R packages' play-by-play) use. A frame that already
    carries ``play_id`` keeps it untouched, whatever it means there, and a frame with no ``id`` is
    returned as is. ``id`` keeps its own dtype; the cast
    is strict, so a non-numeric id raises instead of turning into a null key.

    Args:
        df: a play-by-play frame (may be empty).

    Returns:
        ``df`` with ``play_id`` (Int64) placed immediately after ``id``.
    """
    if "play_id" in df.columns or "id" not in df.columns:
        return df
    cols = df.columns
    at = cols.index("id") + 1
    df = df.with_columns(pl.col("id").cast(pl.Int64).alias("play_id"))
    return df.select([*cols[:at], "play_id", *cols[at:]])


def _cast_id_columns(df: pl.DataFrame, where: str, text_ids: Any = (), stacklevel: int = 3) -> pl.DataFrame:
    """Every ``id`` / ``*_id`` column of a parser's frame through :func:`_cast_ids_int64` (task 5.2).

    A column holding an id that is not an integer is refused there and keeps its dtype. ``text_ids`` names the
    columns that are text by design (NHL stats-rest ``formatted_season_id`` ``"1971-72"``, the country ``id``
    ``"DEU"``): they are never cast, so an all-null or all-digit payload of them keeps its dtype (R986-5). Any
    other refused column warns :class:`~sportsdataverse.errors.SchemaDriftWarning` naming ``where`` and the
    columns (R986-2), as the ESPN parsers do: one text id in a payload otherwise flips that column back to String
    for that call only, silently. ``stacklevel`` is the ``warnings.warn`` one, so a parser can point the warning
    at its own caller (R988-7).
    """
    cols = [c for c in df.columns if (c == "id" or c.endswith("_id")) and c not in text_ids]
    out = _cast_ids_int64(df, cols)
    refused = [c for c in cols if out.schema[c] != pl.Int64 and out[c].null_count() < out.height]
    if refused:
        warnings.warn(
            f"{where}: id columns {refused} hold values that are not integer ids; kept as they came",
            SchemaDriftWarning,
            stacklevel=stacklevel,
        )
    return out


def _as_pandas(df: pl.DataFrame) -> pd.DataFrame:
    """``df.to_pandas()`` with every integer column that has a null as pandas' nullable integer (ACC-2026-0415).

    A plain ``to_pandas()`` makes such a column ``float64``, so one missing count turned the whole column into
    decimals. An integer column with no null keeps numpy's dtype. The values cross as Python ints, so none is rounded.
    """
    import pandas as pd

    out = df.to_pandas()
    for col, dtype in df.schema.items():
        if dtype.is_integer() and df[col].null_count():
            out[col] = pd.array(df[col].to_list(), dtype=str(dtype))
    return out


def _pandas_ids(df: pl.DataFrame, out: pd.DataFrame | None = None) -> pd.DataFrame:
    """``df`` as pandas with every ``Int64`` / ``Int32`` ``id`` / ``*_id`` column as pandas' nullable integer (R981-2).

    A plain ``to_pandas()`` turns an integer column holding a null into ``float64`` (``5.0``), the float id
    the polars side was cast to stop. The values cross as Python ints, so an 18-digit play id stays exact
    (a float64 hop would round it). ``out`` is a pandas frame of the same rows to write the ids into
    instead of :func:`_as_pandas`'s, which keeps the other integer columns whole too.
    """
    import pandas as pd

    if out is None:
        out = _as_pandas(df)
    for col, dtype in df.schema.items():
        if dtype in (pl.Int64, pl.Int32) and (col == "id" or col.endswith("_id")):
            out[col] = pd.array(df[col].to_list(), dtype=str(dtype))
    return out


@overload
def _empty_from_schema(name: str, return_as_pandas: Literal[False] = False, arrow: bool = False) -> pl.DataFrame: ...


@overload
def _empty_from_schema(name: str, return_as_pandas: Literal[True], arrow: bool = False) -> pd.DataFrame: ...


@overload
def _empty_from_schema(name: str, return_as_pandas: bool, arrow: bool = False) -> pl.DataFrame | pd.DataFrame: ...


def _empty_from_schema(name: str, return_as_pandas: bool = False, arrow: bool = False) -> pl.DataFrame | pd.DataFrame:
    """A zero-row frame with the columns and dtypes of the returns table ``name`` (task 5.1).

    ``name`` is the table's path under ``tools/codegen/schemas/`` without ``.yaml`` (``scoreboard``, or a
    league's own ``scoreboard/mbb``), plus ``:<section>`` for one frame of a ``frames`` table or
    ``:<loader>`` for a ``loader_schemas.yaml`` entry. Codegen copies every table a call names into
    ``sportsdataverse/_returns_schemas.py``. ``arrow`` gives the pandas frame Arrow-backed dtypes, for the
    callers whose non-empty pandas result has them.
    """
    from sportsdataverse._returns_schemas import SCHEMAS

    df = pl.DataFrame(schema=SCHEMAS[name])
    if not return_as_pandas:
        return df
    return df.to_pandas(use_pyarrow_extension_array=True) if arrow else _pandas_ids(df)


def _pin_documented(name: str, df: pl.DataFrame) -> pl.DataFrame:
    """Cast ``df``'s columns to the dtypes of the returns table ``name`` wherever no value can change (B-L83).

    A column moves when it is all null (its dtype only reflects what a reader guessed) or when both
    dtypes are numeric and every value survives the round trip (an integer column the pandas hop or a
    missing value turned Float64, or the reverse). It never raises: a value the cast would change or
    reject (a fraction, NaN or inf into an integer, an integer outside the target's range, an Int64
    above 2**53 into Float64) leaves the whole column as it is, as does any non-numeric mismatch, which
    is a parser question, not a cast (R979-4).
    """
    from sportsdataverse._returns_schemas import SCHEMAS

    casts = []
    for col, want in SCHEMAS[name].items():
        if col not in df.columns or df.schema[col] == want:
            continue
        have, values = df.schema[col], df[col].drop_nulls()
        if values.len() == 0:
            casts.append(pl.col(col).cast(want))
        elif have.is_numeric() and want.is_numeric():
            moved = values.cast(want, strict=False)
            if moved.null_count() == 0 and moved.cast(have, strict=False).equals(values):
                casts.append(pl.col(col).cast(want))
    return df.with_columns(casts) if casts else df


def _type_untyped(name: str, df: pl.DataFrame) -> pl.DataFrame:
    """Give the columns of ``df`` that carry no type (``pl.Null``) the dtype the returns table ``name`` documents.

    A release asset stores a column that is empty for a whole season without a type, so loading that season
    alone returned ``pl.Null`` where a load with any other season returned the documented dtype. Only a
    ``pl.Null`` column moves, so no value and no published dtype can change.
    """
    from sportsdataverse._returns_schemas import SCHEMAS

    if pl.Null not in df.dtypes:
        return df
    documented = SCHEMAS[name]
    return df.with_columns(
        pl.col(c).cast(documented[c]) for c, t in df.schema.items() if t == pl.Null and c in documented
    )


def _league_tables(name: str) -> bool:
    """Whether the returns table ``name`` has per-league variants (``scoreboard/mbb``, ``summary/nfl:plays``)."""
    from sportsdataverse._returns_schemas import SCHEMAS

    base = name.split(":", 1)[0]
    return any(k.startswith(base + "/") for k in SCHEMAS)


def _documented_empty(name: str, arrow: bool = False) -> Callable[[_Fn], _Fn]:
    """Decorate a parser or loader so a result with no columns is the documented empty frame (task 5.1).

    The table is ``name``, or the ``documented_table=`` the caller passes: the generated league wrappers pass
    their league's own table (``scoreboard/mbb``), as the league's reference page documents it. Called
    without one, a parser whose table has per-league variants cannot know which applies and keeps its
    zero-width result (R978-1); a zero-row result that has columns is always left as it is.
    """

    def wrap(parse: _Fn) -> _Fn:
        @functools.wraps(parse)
        def wrapper(*args: Any, documented_table: str | None = None, **kwargs: Any) -> Any:
            out = parse(*args, **kwargs)
            table = documented_table or (None if _league_tables(name) else name)
            if table is None or not hasattr(out, "columns") or len(out.columns):
                return out
            return _empty_from_schema(table, return_as_pandas=not isinstance(out, pl.DataFrame), arrow=arrow)

        wrapper.__documented_empty__ = name  # type: ignore[attr-defined]  # the empty-result sweep reads it
        return cast(_Fn, wrapper)

    return wrap


#: A leading zero before a digit: the text a numeric cast would change ("07", "00", "000000").
_ZERO_PADDED = r"^\s*[+-]?0\d"


def _zero_padded(text: pl.Series) -> bool:
    """True when a String column holds digits a numeric cast would lose: ``"00"``, ``"007"``, ``"000000"``.

    The text-to-number casts in the HTML / CSV parsers call a cast lossless when it
    invents no nulls; a leading zero before a digit is the case that check misses
    (jersey ``"00"`` and ``"0"`` both become 0, color ``"000000"`` becomes 0). Such a
    column stays text (A-M18, B-M18, B-M19).
    """
    return bool(text.str.contains(_ZERO_PADDED).any())


def _where(url: str) -> str:
    """``host/path`` of ``url``: never the query string, which can carry an API key."""
    parts = urlsplit(url)
    return f"{parts.netloc}{parts.path}"


def _excerpt(text: str) -> str:
    """A bounded, single-line head of an error body (the error classes redact it)."""
    return " ".join((text or "").split())[:200]


def _espn_not_supported(url: str, text: str) -> bool:
    """ESPN's 400 for a resource it does not publish here, which is "nothing here", not a bad request.

    Core v2 answers ``{"error": {"message": "... not supported ...", "code": 400}}`` for the
    probabilities of a game not yet started, or of any NHL / soccer game ("Probabilities are not
    supported for sport: ..."), and for all-time leaders outside the four pro leagues
    ("getLeadersAllTime not supported for ..."). Checked 2026-11-17.

    A query parameter ESPN does not take is a bad request, not an absent resource, even though
    the message says "not supported": Core v2 ``/athletes?active=true`` answers
    ``"'active' query param not supported for sport/league"`` for soccer, the CFL and most
    basketball leagues (2026-12-05). That one stays a 400 (``ValueError``).
    """
    host = urlsplit(url).netloc.lower()
    message = (text or "").lower()
    return (
        (host == "espn.com" or host.endswith(".espn.com"))
        and "not supported" in message
        and "query param" not in message
    )


def _check_status(url: str, status: Any, text: str = "", *, label: str | None = None) -> None:
    """Raise unless ``status`` is 2xx, so a failed fetch never reaches a parser as data.

    * 404 -> :class:`~sportsdataverse.errors.NoDataError`: the host answered "nothing here".
      So does an ESPN 400 saying the resource is "not supported" (:func:`_espn_not_supported`).
    * 400 / 422 -> :class:`ValueError`: the request itself is wrong; retrying cannot help. That
      includes ESPN's "query param not supported" 400.
    * anything else (a 401/403/429/5xx that outlived the retries) ->
      :class:`~sportsdataverse.errors.AssetFetchError`: the answer is unknown.

    Every message names host, path and status (or ``label``, for a caller with a more
    telling name for the request) plus a bounded excerpt of the body; the error
    classes redact credentials, and the query string is never quoted.
    """
    if isinstance(status, int) and 200 <= status < 300:
        return
    where = label or _where(url)
    if status == 404:
        raise NoDataError(f"{where} answered HTTP 404")
    if status == 400 and _espn_not_supported(url, text):
        raise NoDataError(f"{where} answered HTTP 400: {_excerpt(text)}")
    if status in (400, 422):
        raise ValueError(_redact_secrets(f"{where} rejected the request: HTTP {status}: {_excerpt(text)}"))
    raise AssetFetchError(f"{where} answered HTTP {status}: {_excerpt(text)}")


# Only the top-level shape is checked here. Each parser validates its own fields.
_JsonData = dict[str, object] | list[object] | str


def _json_text(url: str, status: object, text: str) -> _JsonData:
    """Decode a ``(status, text)`` transport answer under the error vocabulary.

    A successful response returns its decoded object, array or allowlisted string.
    HTTP 204 and 205 return ``{}`` without reading the body.
    A 200 with an EMPTY body is not "nothing": barttorvik's block, pro.nfl.com's
    rejected params and stats-host throttling all answer that way, so it raises
    :class:`~sportsdataverse.errors.AssetFetchError`, as does any non-JSON 2xx body.
    A non-2xx raises per :func:`_check_status`; so does a 2xx carrying an error
    envelope or a bare JSON scalar (see :func:`_json_data`).
    """
    _check_status(url, status, text)
    if status in (204, 205):
        return {}
    if not (text or "").strip():
        raise AssetFetchError(f"{_where(url)} answered HTTP {status} with an empty body")
    try:
        body = json.loads(text)
    except ValueError:  # its ``.doc`` is the whole body: never chain it as __context__
        pass
    else:
        return _json_data(url, status, body)
    raise AssetFetchError(f"{_where(url)} answered HTTP {status} with a non-JSON body: {_excerpt(text)}")


def _json_data(url: str, status: object, body: object) -> _JsonData:
    """A decoded 2xx JSON body, refused when it is not data.

    * A JSON ``null``, number, string or boolean is no payload any parser reads, so it
      raises :class:`~sportsdataverse.errors.AssetFetchError` (B-GB-16): the fetch failed.
      The one exception is a string from a route that answers one by design
      (:data:`~sportsdataverse.errors._STRING_ROUTES`, OpenLigaDB's last-change timestamp).
    * ESPN's ``{"code": 4xx/5xx, "message": ...}`` error envelope is classified by its
      code like an HTTP status (A-M13): 404 -> ``NoDataError``, 400 / 422 ->
      ``ValueError``, anything else -> ``AssetFetchError``.
    """
    if isinstance(body, str) and _string_route(url):
        return body
    if not isinstance(body, (dict, list)):
        raise AssetFetchError(
            f"{_where(url)} answered HTTP {status} with a JSON {type(body).__name__}, not an object or array: "
            f"{_excerpt(json.dumps(body))}"
        )
    code = _error_envelope_code(body)
    if code is not None and isinstance(body, dict):
        _check_status(url, code, str(body["message"]), label=f"{_where(url)} (a 2xx error envelope)")
    return body


@contextmanager
def _transport_errors(url: str) -> Iterator[None]:
    """Surface a connection failure that outlived the retries as ``AssetFetchError``.

    ``dl_utils.download`` re-raises the last ``requests.RequestException`` (a timeout,
    a reset, DNS) once its retry budget is spent; that is a failed fetch too, so it is
    re-raised as :class:`~sportsdataverse.errors.AssetFetchError` chained to the
    original, redacted here first: ``download`` redacts its own, but a curl_cffi
    transport (nba_stats, sports247, euro hockey) does not, and its message can quote
    a proxy URL or a keyed query string. Wrap the transport call only::

        with _transport_errors(url):
            resp = download(url=url, params=params)

    ponytail: catches ``OSError``, the common base of ``requests.RequestException``
    and curl_cffi's ``RequestException`` (the 247Sports transports), so one guard
    covers both; ``NoDataError`` is not an ``OSError`` and passes through.
    """
    try:
        yield
    except OSError as exc:
        from sportsdataverse.dl_utils import _redact_exception

        _redact_exception(exc)
        raise AssetFetchError(f"{_where(url)}: fetch failed after retries: {type(exc).__name__}") from exc


class _NoContent(NoDataError):
    """A 204 / 205 met below a hand-written runtime's ``_get`` (see :func:`_no_content_is_empty`).

    A ``NoDataError``, so on a path that is not a getter (a public season-id resolver sharing the
    runtime's fetch) it still means what a 204 means: the fetch succeeded and there is nothing here.
    """


def _check_no_content(status: Any) -> None:
    """Raise :class:`_NoContent` for a 204 / 205: no content by definition, so no body check may read it.

    The shared chokepoints answer such a status with ``{}`` (:func:`_json_text`). A runtime that reads
    its own body (an envelope, a row count, an HTML page) calls this right after the transport, and its
    ``_get`` carries :func:`_no_content_is_empty`, so the 204 reaches the caller as the same ``{}``
    instead of a failed envelope or row check (EX-SYNC-a).
    """
    if status in (204, 205):
        raise _NoContent(f"answered HTTP {status}: no content")


_Fn = TypeVar("_Fn", bound=Callable[..., Any])


def _no_content_is_empty(get: _Fn) -> _Fn:
    """Wrap a data getter (a runtime's ``_get``) so a 204 / 205 anywhere below it returns ``{}``.

    ``_NoContent`` is private: every public function that can meet one carries this decorator or
    :func:`_no_content_is_unknown` (tests/codegen/test_runtime_errors.py checks it).
    """

    @functools.wraps(get)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return get(*args, **kwargs)
        except _NoContent:
            return {}

    return cast(_Fn, wrapper)


@contextmanager
def _no_content_unknown(where: str) -> Iterator[None]:
    """A lookup or bootstrap (a token page, a session page, a season list, a snapshot pointer) that answers
    204 / 205 leaves nothing to read, so the answer is unknown: :class:`AssetFetchError`, never the data
    request's ``{}`` (R4.1b-d-1)."""
    try:
        yield
    except _NoContent as exc:
        raise AssetFetchError(f"{where}: the lookup {exc}, so the answer is unknown") from None


def _no_content_is_unknown(fn: _Fn) -> _Fn:
    """:func:`_no_content_unknown` around a whole lookup function (a public season resolver, a token reader)."""

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        with _no_content_unknown(getattr(fn, "__qualname__", "a lookup")):
            return fn(*args, **kwargs)

    return cast(_Fn, wrapper)


def _no_content_transport(transport: Callable[..., Any] | None = None) -> Callable[..., Any]:
    """A ``transport`` for :func:`_download_json` that raises :class:`_NoContent` on a 204 / 205.

    For a runtime whose ``_get`` carries :func:`_no_content_is_empty`. ``transport`` defaults to this
    module's ``download``, looked up at call time, so a test that patches ``_codegen_runtime.download``
    (or passes its own module's ``download``) still intercepts the request.
    """

    def call(**kwargs: Any) -> Any:
        resp = (transport or download)(**kwargs)
        _check_no_content(getattr(resp, "status_code", None))
        return resp

    return call


def _check_response(resp: Any, url: str) -> None:
    """:func:`_check_status` for a :func:`~sportsdataverse.dl_utils.download` response.

    ``download`` has already raised :class:`~sportsdataverse.errors.NoDataError` for a
    404 and for ESPN's 200-with-``code: 404`` body, and retried 403/408/429/5xx; what
    reaches here is a final answer. The body is only decoded on the failure path.
    """
    if resp is None:
        raise AssetFetchError(f"{_where(url)}: no response")
    status = getattr(resp, "status_code", 200)
    if not (isinstance(status, int) and 200 <= status < 300):
        _check_status(url, status, getattr(resp, "text", "") or "")


def _text_body(resp: Any, url: str, *, html: bool = True) -> str:
    """The checked body of a text (CSV / HTML) response; an empty 200 raises like :func:`_json_text`.

    ``html=False`` is for a getter that never serves a page (a CSV or JSON host): a 2xx
    body that opens with ``<`` is then a challenge or error page, not data, and raises
    :class:`~sportsdataverse.errors.AssetFetchError` (A-L63). No CSV starts with ``<``.
    """
    _check_response(resp, url)
    text = getattr(resp, "text", "") or ""
    status = getattr(resp, "status_code", 200)
    if not text.strip() and status not in (204, 205):
        raise AssetFetchError(f"{_where(url)} answered HTTP {status} with an empty body")
    # Requests may decode a UTF-8 BOM as Latin-1 on text/plain. Inspect the prefix only.
    if not html and text.lstrip("\ufeff \t\r\n").removeprefix("\u00ef\u00bb\u00bf").lstrip().startswith("<"):
        raise AssetFetchError(f"{_where(url)} answered HTTP {status} with a page, not data: {_excerpt(text)}")
    return text


def _json_body(resp: Any, url: str) -> Any:
    """Decode a :func:`~sportsdataverse.dl_utils.download` response like :func:`_json_text`."""
    _check_response(resp, url)
    status = getattr(resp, "status_code", 200)
    try:
        body = resp.json()
    except ValueError:  # decoded again below, outside this handler, so the error never chains it
        pass
    else:
        return _json_data(url, status, body)
    return _json_text(url, status, getattr(resp, "text", "") or "")


def _json_collection(body: object, url: str) -> dict[str, Any] | list[Any]:
    """Narrow decoded data for readers that cannot handle even allowlisted JSON strings."""
    if isinstance(body, (dict, list)):
        return body
    raise AssetFetchError(f"{_where(url)} expected a JSON object or array")


def _referer_get(
    fetch: Callable[..., Any], referer: str, url: str, params: dict | None, kwargs: dict[str, Any]
) -> dict[str, Any] | list[Any]:
    """The shared body of the ``mls_api`` / ``nwsl_api`` getters (A-L8): GET ``url`` as JSON with a site
    ``Referer`` and :data:`_CHROME_UA`, a caller's ``headers`` mapping winning key-by-key.

    ``fetch`` is the calling module's own ``download``, read at call time, so patching
    ``<runtime>.download`` still reaches the request.
    """
    headers = {"Referer": referer, "User-Agent": _CHROME_UA, **(kwargs.pop("headers", None) or {})}
    clean = {k: v for k, v in (params or {}).items() if v is not None}
    with _transport_errors(url):
        resp = fetch(url=url, params=clean, headers=headers, **kwargs)
    return _json_collection(_json_body(resp, url), url)


#: Re-fetches of a 2xx JSON body that arrived cut off (see :func:`_download_json`).
_TRUNCATED_JSON_RETRIES = 2
_TRUNCATED_JSON_DELAY = 1.0


def _truncated_json(resp: Any) -> bool:
    """A 2xx body that opens like JSON (``{`` / ``[``) but does not decode.

    A body that decodes was refused for what it says (an error envelope), not cut off.
    """
    status = getattr(resp, "status_code", 200)
    text = (getattr(resp, "text", "") or "").lstrip()
    if not (isinstance(status, int) and 200 <= status < 300 and text[:1] in ("{", "[")):
        return False
    try:
        json.loads(text)
    except ValueError:
        return True
    return False


def _download_json(transport: Callable[..., Any], url: str, **kwargs: Any) -> Any:
    """``transport(url=url, **kwargs)`` decoded under the error vocabulary (see :func:`_get`).

    The hand-written scrapers pass their own module-level ``download`` as
    ``transport``, so a test that monkeypatches ``<module>.download`` still
    intercepts the request.

    A 2xx body that starts as JSON but does not parse was cut off in transit, so it
    is fetched again, up to :data:`_TRUNCATED_JSON_RETRIES` times, before it raises
    :class:`~sportsdataverse.errors.AssetFetchError`. Yahoo's CFB scoreboard did this
    on about 1 week in 35 (2026-10-12); the crosswalk skipped the week and dropped
    its Yahoo matches. An HTML or empty 2xx body is a real answer and raises at once.
    """
    for attempt in range(_TRUNCATED_JSON_RETRIES + 1):
        with _transport_errors(url):
            resp = transport(url=url, **kwargs)
        try:
            return _json_body(resp, url)
        except AssetFetchError:
            if attempt == _TRUNCATED_JSON_RETRIES or not _truncated_json(resp):
                raise
        logger.warning(
            "%s answered a truncated JSON body; re-fetching [%d/%d]", _where(url), attempt + 1, _TRUNCATED_JSON_RETRIES
        )
        time.sleep(_TRUNCATED_JSON_DELAY * (attempt + 1))
    raise AssertionError("unreachable")  # pragma: no cover


def _get(
    url: str,
    params: dict | None = None,
    data: Any = None,
    json: Any = None,
    *,
    transport: Callable[..., Any] | None = None,
    **kwargs: Any,
) -> Any:
    """GET ``url`` as JSON, or POST it when a ``data`` (form) or ``json`` body is given.

    Strips ``None`` params, and the ``None`` fields of a dict body, so a body endpoint
    (``body: form|json``) can run on this shared getter: ``params`` stays the query string.

    ``transport`` replaces :func:`~sportsdataverse.dl_utils.download` (a runtime passes
    :func:`_no_content_transport` to see a 204 / 205 instead of its ``{}``).

    Raises:
        NoDataError: the host answered 404 (or ESPN 200 with ``code: 404``, or an ESPN 400
            saying the resource is "not supported").
        ValueError: the host answered 400 / 422 -- the request is wrong.
        AssetFetchError: any other non-2xx after retries, a connection failure after
            retries, or a 2xx whose body is empty (not 204/205) or not JSON.
    """
    clean = {k: v for k, v in (params or {}).items() if v is not None}
    for kind, body in (("data", data), ("json_body", json)):  # download names its JSON body json_body
        if body is not None:
            kwargs[kind] = {k: v for k, v in body.items() if v is not None} if isinstance(body, dict) else body
    return _download_json(transport or download, url, params=clean, **kwargs)


# Requests in flight at once while following links: ESPN Core v2 answers 403 under heavier load.
_LINK_WORKERS = 10


def _linked_ids(detail: dict) -> dict:
    """``detail`` with the ``id`` of each link it holds, where the link names one.

    A coach's ``team`` is ``{"$ref": ".../teams/5?lang=en"}``: it becomes ``{"$ref": ..., "id": 5}``. Only a link
    to the plural of its own key counts, so ``college`` -> ``colleges/2000`` but not ``statistics/0``.
    """
    out = dict(detail)
    for key, value in detail.items():
        if isinstance(value, dict) and "id" not in value and isinstance(value.get("$ref"), str):
            found = re.search(rf"/{re.escape(key)}s/(\d+)$", value["$ref"].split("?", 1)[0])
            if found:
                out[key] = {**value, "id": int(found.group(1))}
    return out


_Payload = TypeVar("_Payload")


def _follow_links(payload: _Payload, **kwargs: Any) -> _Payload | dict[str, object]:
    """A Core v2 list with the resource behind each ``{"$ref": url}`` item in the item's place.

    ESPN lists venues, coaches, athletes, seasons and more as links only. Each distinct link is fetched once,
    :data:`_LINK_WORKERS` at a time, with the caller's ``download`` arguments. An item keeps its own ``$ref``
    and its place. An item that is not a bare link, and a payload without ``items``, come back as they are.

    Returns:
        A new object with resource rows in order, or the original payload unchanged
        when there are no bare links to follow. Other fields remain unvalidated.

    Raises:
        AssetFetchError: no link could be read, and at least one failed for a reason other than a 404.

    Warns:
        UserWarning: some links could not be read. Their items stay links, so their other columns are null.
    """
    if not isinstance(payload, dict):
        return payload
    items = payload.get("items")
    if not isinstance(items, list):
        return payload
    links = [
        i["$ref"] if isinstance(i, dict) and set(i) == {"$ref"} and isinstance(i["$ref"], str) else None for i in items
    ]
    distinct = list(dict.fromkeys(link for link in links if link))
    if not distinct:
        return payload

    def fetch(link: str) -> dict | Exception:
        try:
            detail = _download_json(download, re.sub(r"^http://", "https://", link), **kwargs)
        except (NoDataError, AssetFetchError, ValueError) as exc:
            return exc
        return detail if isinstance(detail, dict) else AssetFetchError(f"{_where(link)} did not answer an object")

    with ThreadPoolExecutor(max_workers=min(_LINK_WORKERS, len(distinct))) as pool:
        answers = dict(zip(distinct, pool.map(fetch, distinct), strict=True))
    failed = [a for a in answers.values() if isinstance(a, Exception)]
    if failed:
        broken = next((e for e in failed if isinstance(e, AssetFetchError)), None)
        if broken is not None and len(failed) == len(distinct):
            raise AssetFetchError(f"none of the {len(distinct)} links in the list could be read: {broken}") from broken
        warnings.warn(
            f"{len(failed)} of {len(distinct)} links could not be read, so those rows hold only the link: {failed[0]}",
            UserWarning,
            stacklevel=3,
        )
    followed = []
    for item, link in zip(items, links, strict=True):
        detail = answers.get(link) if link else None
        followed.append({**_linked_ids(detail), "$ref": link} if isinstance(detail, dict) else item)
    return {**payload, "items": followed}


def _integral(value: Any) -> int | None:
    """``value`` as an ``int`` when it is a whole number (an int, a numpy integer, ``2024.0``), else ``None``.

    A bool is not a number here: ``True`` as a season or an id is a caller's mistake.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, numbers.Real) and float(value).is_integer():
        return int(float(value))
    return None


def _is_many(value: Any) -> bool:
    """An iterable of values (list, tuple, set, range, numpy array, polars / pandas Series), not one value."""
    return not isinstance(value, (str, bytes)) and hasattr(value, "__iter__")


def _wire_text(value: Any) -> str:
    """One query / path value as the text the host receives (A-M16).

    A whole number goes through ``int``, so ``2024.0`` and ``np.int64(2024)`` are
    ``"2024"``, never ``"2024.0"``; a bool is the lowercase ``"true"``/``"false"``.

    Raises:
        ValueError: ``value`` is itself a collection.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    whole = _integral(value)
    if whole is not None:
        return str(whole)
    if _is_many(value):
        raise ValueError(f"expected a single value, got {type(value).__name__} {value!r}")
    return str(value)


def _id_text(value: Any) -> str:
    """An id read from a hand-built row as the text ESPN uses (B-GB-22): :func:`_wire_text`, or ``""`` when missing.

    A float id goes through ``int`` (``401671775.0`` -> ``"401671775"``; ``str`` gave
    ``"401671775.0"``, which matches no ESPN id). ``None``, NaN and ``pandas.NA`` -- how a
    pandas-built id-map row carries a missing id -- are ``""``, never ``"None"`` / ``"nan"``.
    """
    try:
        if value is None or value != value:  # NaN is the one value unequal to itself
            return ""
    except TypeError:  # pandas.NA: its comparison is NA, whose truth value raises
        return ""
    return _wire_text(value)


def _csv(values: Any) -> str | None:
    """Join an iterable into a comma-separated string; pass scalar / None through.

    Any iterable joins (a numpy array, a polars Series and a range included); a set
    joins sorted, so the request does not depend on hash order. Each item is
    :func:`_wire_text`.
    """
    if values is None:
        return None
    if not _is_many(values):
        return _wire_text(values)
    items = sorted(values) if isinstance(values, (set, frozenset)) else values
    return ",".join(_wire_text(v) for v in items)


def _path_seg(value: Any) -> str:
    """A path parameter as one URL segment: :func:`_wire_text`, percent-quoted (A-N2).

    ``team_id="13/roster"`` is the segment ``13%2Froster``; unquoted, it changed the route.
    """
    return quote(_wire_text(value), safe="")


#: Keyword arguments a generated ESPN wrapper forwards through ``_get`` to ``download``. A body
#: (``data`` / ``json_body``) is not one: it would silently turn the wrapper's GET into an uncached
#: POST.
_GET_KWARGS = frozenset(inspect.signature(download).parameters) - {"url", "params", "data", "json_body"}


def _check_kwargs(fn: str, kwargs: dict) -> None:
    """Refuse a keyword ``fn`` cannot use before any request (A-N3).

    A misspelled query kwarg (``date=`` for ``dates=``) used to fail inside ``download``
    as ``download() got an unexpected keyword argument``, naming the wrong function.

    Raises:
        TypeError: ``kwargs`` holds a name ``download`` does not take.
    """
    bad = sorted(set(kwargs) - _GET_KWARGS)
    if bad:
        names = ", ".join(repr(k) for k in bad)
        raise TypeError(
            f"{fn}() got an unexpected keyword argument {names}; "
            f"besides its own parameters it accepts {', '.join(sorted(_GET_KWARGS))} and params"
        )


_TRUE_TEXT = frozenset({"true", "1"})
_FALSE_TEXT = frozenset({"false", "0"})


def bool_str(value: Any, name: str = "value") -> str | None:
    """Coerce a truthy/falsey value to the lowercase ``"true"``/``"false"`` ESPN expects.

    Passes ``None`` through unchanged so ``_get`` still strips it. A string is parsed,
    not tested for truth: ``"false"`` and ``"0"`` are ``"false"`` (A-M17).

    Args:
        value: a bool (or anything with a truth value), one of ``"true"`` / ``"false"`` /
            ``"1"`` / ``"0"`` in any case, or ``None``.
        name: the parameter ``value`` came from; the ``ValueError`` names it.

    Returns:
        ``"true"`` / ``"false"``, or ``None`` when ``value`` is ``None``.

    Raises:
        ValueError: ``value`` is a string other than true / false / 1 / 0 (any case);
            the message names the parameter ``name``.

    Example:
        Basic use::

            from sportsdataverse._codegen_runtime import bool_str

            bool_str("False", name="active")
            # 'false'
    """
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip().lower()
        if text in _TRUE_TEXT:
            return "true"
        if text in _FALSE_TEXT:
            return "false"
        raise ValueError(f"{name} must be a bool or one of 'true'/'false'/'1'/'0'; got {value!r}")
    return "true" if value else "false"


def _season(value: Any) -> int:
    """One season as an ``int`` year (see :func:`_as_season_list`)."""
    whole = _integral(value)
    if whole is not None:
        return whole
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            pass
    raise ValueError(f"seasons must be a year or an iterable of years; got {value!r}")


def _as_season_list(seasons: Any) -> list[int]:
    """Normalize an int / iterable of seasons to a list of ints (A-M6).

    A numpy integer, ``2024.0``, a numpy array and a polars Series all work; a
    fractional year, a bool, ``None`` and non-numeric text raise ``ValueError``
    before any request (``2024.5`` used to truncate to ``2024``).
    """
    if _is_many(seasons):
        return [_season(s) for s in seasons]
    return [_season(seasons)]


def cli_warn(msg: str) -> None:
    """Emit a non-fatal warning (used by 404-safe loaders for skipped seasons)."""
    import warnings

    warnings.warn(msg, stacklevel=2)


def _fetch_release_parquet(url: str) -> pl.DataFrame:
    """Read a release parquet, RAISING when the asset is missing.

    The read stays a direct read, and the bytes deliberately do NOT go through the
    HTTP gateway: :func:`_release_bytes` reads the whole body with urllib, as polars'
    own URL read does, and pyarrow parses it from memory, while a trip through
    ``download`` holds an extra ``requests`` copy of the compressed file. Measured on the
    59 MB ``play_by_play_2025.parquet`` (best of 3, one read per process, identical
    imports): direct 1010 MB / 6.0s versus buffered 1081 MB / 10.5s -- +7% peak RSS and
    +75% wall. Routing through a temp file or a
    zero-copy ``pa.py_buffer`` was no better. See issue #397.

    What DOES go through the gateway is the *classification* of a failure. When the
    direct read fails we ask ``download`` what the server actually said instead of
    pattern-matching the reader's exception message (:func:`_classify_release_failure`):

    * a 404 raises :class:`~sportsdataverse.errors.NoDataError` -- the asset is
      genuinely absent;
    * any other non-2xx -- notably a 403 or a rate limit that outlived the retry
      budget -- and a refused or reset connection raise
      :class:`~sportsdataverse.errors.AssetFetchError`, so a fetch that FAILED is never
      confused with an asset that is ABSENT;
    * a reachable asset is read once more, so a failure in transit (B-L74) recovers; a
      second transport failure is classified the same way (404 -> ``NoDataError``,
      anything else -> ``AssetFetchError``).

    Only a transport failure (``OSError``, ``http.client.HTTPException``) is classified.
    A parse or schema error from a body that arrived whole is the asset's own and is
    re-raised at once, without a second fetch. The classification is a one-byte ranged
    GET, so it never re-downloads the asset (A-N10).

    The read honors ``SDV_PY_HTTP_TIMEOUT`` (default 30 s per socket operation), like the
    rest of the HTTP layer, so a server that accepts the connection and never answers is a
    failed fetch, not a hang.

    R-producer assets can carry an ``arrow.r.vctrs`` field-extension whose metadata is
    raw RDS bytes (not UTF-8) -- e.g. a ``glue`` character column. polars' arrow-FFI
    import panics on that metadata (``pyo3 PanicException``, a ``BaseException`` that
    an ``except Exception`` handler never sees), so on panic we re-read via pyarrow
    with all field/schema metadata stripped; the storage types are plain, so this is
    lossless.

    Use :func:`_read_release_parquet` instead when a missing season should be skipped
    rather than raised.
    """
    import http.client
    import urllib.error

    # The fetch and the parse are separate steps: pyarrow reports a corrupt footer as a
    # plain OSError ("Couldn't deserialize thrift"), which must not read as a failed fetch.
    try:
        data = _release_bytes(url)
    except (OSError, http.client.HTTPException) as e:  # a transport failure: classified below
        original: BaseException = e
    else:
        return _parse_release(url, data)  # a parse error is the asset's own: raised at once

    _classify_release_failure(url, original)
    # Reachable (B-L74): a read that failed in transit succeeds now. A second transport
    # failure is classified like the first.
    try:
        data = _release_bytes(url)  # the second read, after the probe
    except urllib.error.HTTPError as e:
        e.close()  # its unread body holds the socket open
        if e.code == 404:
            raise NoDataError(f"{_where(url)}: release asset not found (HTTP 404)") from e
        raise AssetFetchError(f"release asset fetch failed with HTTP {e.code}: {url}") from e
    except (OSError, http.client.HTTPException) as e:
        raise AssetFetchError(f"{_where(url)}: release asset read failed: {type(e).__name__}") from e
    return _parse_release(url, data)  # the asset, read after the probe


def _release_bytes(url: str) -> io.BytesIO:
    """The asset's whole body as a buffer, read the way polars reads a URL (urllib, no gateway; #397).

    Returned as ``io.BytesIO(f.read())`` and handed on as that one object (R898-14): the bytes
    have no other reference, so polars' ``getbuffer()`` shares them instead of copying the asset.
    """
    import urllib.request

    from sportsdataverse.dl_utils import _DEFAULT_TIMEOUT, _ENV_TIMEOUT, _env_int

    with urllib.request.urlopen(url, timeout=_env_int(_ENV_TIMEOUT, _DEFAULT_TIMEOUT)) as f:
        return io.BytesIO(f.read())


def _parse_release(url: str, data: io.BytesIO) -> pl.DataFrame:
    """Parse a release buffer with pyarrow; on pyo3's metadata panic, re-read with the metadata stripped."""
    try:
        return pl.read_parquet(data, use_pyarrow=True)
    except BaseException as e:  # pyo3's PanicException does not subclass Exception
        if type(e).__name__ != "PanicException":
            raise  # a parse error is the asset's own; never turn Ctrl-C / SystemExit into an HTTP call
        return _read_parquet_stripped_metadata(url)


#: One byte answers "is the asset there?" without re-downloading a 20-59 MB file (A-N10).
_PROBE_HEADERS = {"Range": "bytes=0-0"}


def _classify_release_failure(url: str, original: BaseException) -> None:
    """Raise what the server says about an asset Arrow failed to read; return when it is reachable.

    A 404 raises :class:`~sportsdataverse.errors.NoDataError` (from ``download``); a refused
    or reset connection after the retries (A-M9) and any other non-2xx raise
    :class:`~sportsdataverse.errors.AssetFetchError` chained to ``original``. The release
    CDN answers the ranged GET 206, a host that ignores ``Range`` 200, and a zero-byte
    asset 416: all three are reachable, so the caller reads again.
    """
    import urllib.error

    if isinstance(original, urllib.error.HTTPError):
        original.close()  # the first read's error response holds its socket open (R898-13)
    with _transport_errors(url):
        resp = download(url, headers=_PROBE_HEADERS)
    status = getattr(resp, "status_code", None)
    if isinstance(status, int) and not (200 <= status < 300 or status == 416):
        raise AssetFetchError(f"release asset fetch failed with HTTP {status}: {url}") from original


def _read_release_parquet(url: str) -> pl.DataFrame | None:
    """404-safe read: ``None`` when the asset is absent (season-gap-tolerant loaders).

    Thin wrapper over :func:`_fetch_release_parquet` -- identical read path and
    identical failure classification. The ONLY difference is that a genuinely missing
    asset becomes ``None`` so the caller can skip that season, while a failed fetch
    (``AssetFetchError``) still propagates. Keeping the two apart in one place is what
    stops a rate-limited season from being recorded as an empty one.
    """
    from sportsdataverse.errors import NoDataError

    try:
        return _fetch_release_parquet(url)
    except NoDataError:
        return None


def _read_parquet_stripped_metadata(url: str) -> pl.DataFrame:
    """Fetch a parquet and load it with every field/schema metadata entry dropped.

    Classifies the refetch the same way the caller does. This path runs only after
    a panic, so it issues its OWN request -- and that one can fail even though the
    first read reached the asset. Without the status check, a 403 or 5xx body would
    be handed to ``pq.read_table`` and surface as a parquet parse error, which is
    precisely the "failed fetch wearing the wrong clothes" this module exists to
    prevent. A 404 still arrives as ``NoDataError`` from ``download``.
    """
    with _transport_errors(url):  # A-M9: a dead connection is a failed fetch, not a requests error
        resp = download(url)
    status = getattr(resp, "status_code", None)
    if status is not None and status != 200:
        raise AssetFetchError(f"release asset fetch failed with HTTP {status}: {url}")
    return _parse_plain_parquet(resp.content)


def _parse_plain_parquet(content: bytes) -> pl.DataFrame:
    """Strip non-UTF-8 schema and field metadata before crossing the Arrow boundary."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    tbl = pq.read_table(io.BytesIO(content))
    plain = pa.schema([pa.field(f.name, f.type) for f in tbl.schema])
    out = pl.from_arrow(tbl.cast(plain).replace_schema_metadata(None))
    assert isinstance(out, pl.DataFrame)
    return out


def _fetch_csv(url: str, **read_csv_kwargs: Any) -> pl.DataFrame:
    """Read a remote CSV through the HTTP gateway, under the error vocabulary (A-M11).

    A CSV is small, so unlike :func:`_fetch_release_parquet` its bytes go through
    ``download``, and its 429/5xx backoff and the vocabulary come with them. Handed a
    URL, polars 2.0's own reader raises a bare ``OSError`` for every HTTP failure, so a
    missing file, a rate limit and a dead connection were indistinguishable.

    Raises:
        NoDataError: the host answered 404.
        ValueError: the host answered 400 / 422.
        AssetFetchError: any other non-2xx after retries, a connection failure after
            retries, or a 2xx whose body is empty or a page rather than CSV.
    """
    return pl.read_csv(_csv_bytes(url), **read_csv_kwargs)


def _csv_bytes(url: str) -> io.BytesIO:
    """Validate the HTTP response before decoding, preserving the original bytes for format detection."""
    with _transport_errors(url):
        resp = download(url)
    _text_body(resp, url, html=False)
    return io.BytesIO(resp.content)


def format_nhl_season(season: Any) -> str | None:
    """Normalize an NHL season to the 8-digit ``"20242025"`` form the api-web host wants.

    Accepts a 4-digit end year (``2025`` -> ``"20242025"``) or an already-8-digit
    string/int (``"20242025"`` -> ``"20242025"``). ``None`` passes through.
    """
    if season is None:
        return None
    s = str(season)
    if len(s) == 8 and s.isdigit():
        return s
    if len(s) == 4 and s.isdigit():
        return f"{int(s) - 1}{s}"
    raise ValueError(f"Unrecognized NHL season {season!r}")
