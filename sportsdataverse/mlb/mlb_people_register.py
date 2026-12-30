"""Chadwick Baseball Bureau person register: the cross-provider baseball person id table."""

from __future__ import annotations

import unicodedata
import warnings
from collections.abc import Iterable
from difflib import get_close_matches
from typing import TYPE_CHECKING, cast

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas, _cast_ids_int64, _fetch_csv
from sportsdataverse.errors import SchemaDriftWarning

if TYPE_CHECKING:  # pragma: no cover
    from collections.abc import Sequence

    import pandas as pd

__all__ = [
    "load_mlb_chadwick_countries",
    "load_mlb_chadwick_links",
    "load_mlb_chadwick_names",
    "load_mlb_chadwick_register",
    "mlb_playerid_lookup",
    "mlb_playerid_reverse_lookup",
]

CHADWICK_REGISTER_URL = "https://raw.githubusercontent.com/chadwickbureau/register/master/data/{name}.csv"
CHADWICK_REGISTER_PEOPLE_URL = (
    "https://raw.githubusercontent.com/chadwickbureau/register/master/data/people-{shard}.csv"
)
# The register splits ``people`` into 16 shards by the first hex digit of ``key_person``.
_SHARDS = "0123456789abcdef"

# Every column is read as Utf8 (infer_schema_length=0), then these are cast to Int64 through
# _cast_ids_int64, which refuses (keeps as text) any column a value would not survive. So
# ``key_mlbam`` joins straight onto the Int64 MLBAM ids of load_mlb_pbp (batter_id /
# pitcher_id), load_mlb_statcast and the model loaders. ``key_npb`` stays text on purpose: NPB
# ids are zero-padded ("01405134") and an integer would drop the padding.
_INT_COLUMNS = (
    "key_mlbam",
    "key_fangraphs",
    "birth_year",
    "birth_month",
    "birth_day",
    "death_year",
    "death_month",
    "death_day",
    "pro_played_first",
    "pro_played_last",
    "mlb_played_first",
    "mlb_played_last",
    "col_played_first",
    "col_played_last",
    "pro_managed_first",
    "pro_managed_last",
    "mlb_managed_first",
    "mlb_managed_last",
    "col_managed_first",
    "col_managed_last",
    "pro_umpired_first",
    "pro_umpired_last",
    "mlb_umpired_first",
    "mlb_umpired_last",
)


def load_mlb_chadwick_register(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load the Chadwick Baseball Bureau person register (every baseball person id crosswalk).

    One row per person (players, managers, umpires, coaches in any league) with their id in each
    provider the register tracks, names, birth/death dates and first/last seasons. The 16
    ``people`` shards are read from the register's GitHub repository on every call. License:
    ODC-By 1.0; credit the Chadwick Baseball Bureau when you redistribute derived data.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per person (about 528,000; ``key_person`` is unique). ``key_mlbam``
        is Int64 and joins the Int64 MLBAM ids of ``load_mlb_pbp`` (``batter_id``, ``pitcher_id``)
        and ``load_mlb_statcast``; ``key_npb`` keeps its zero padding as Utf8. An Int64 column
        holding a value upstream that is not an integer comes back as Utf8 with a ``SchemaDriftWarning``.

        | col_name | type | description |
        |:---|:---|:---|
        | key_person | Utf8 | Register primary person key (8 hex characters) |
        | key_uuid | Utf8 | Register UUID for the person |
        | key_mlbam | Int64 | MLB Advanced Media (MLB Stats API / Statcast) person id |
        | key_retro | Utf8 | Retrosheet person id |
        | key_bbref | Utf8 | Baseball-Reference major-league player id |
        | key_bbref_minors | Utf8 | Baseball-Reference minor-league / register id |
        | key_fangraphs | Int64 | FanGraphs player id |
        | key_npb | Utf8 | Nippon Professional Baseball player id (zero-padded, 8 digits) |
        | key_sr_nfl | Utf8 | Sports-Reference pro football id (multi-sport athletes) |
        | key_sr_nba | Utf8 | Sports-Reference pro basketball id (multi-sport athletes) |
        | key_sr_nhl | Utf8 | Sports-Reference hockey id (multi-sport athletes) |
        | key_wikidata | Utf8 | Wikidata entity id |
        | name_last | Utf8 | Last name |
        | name_first | Utf8 | First name (as commonly used) |
        | name_given | Utf8 | Given (full first and middle) name |
        | name_suffix | Utf8 | Name suffix (Jr., III, ...) |
        | name_matrilineal | Utf8 | Matrilineal surname |
        | name_nick | Utf8 | Nickname |
        | birth_year | Int64 | Birth year |
        | birth_month | Int64 | Birth month |
        | birth_day | Int64 | Birth day |
        | death_year | Int64 | Death year |
        | death_month | Int64 | Death month |
        | death_day | Int64 | Death day |
        | pro_played_first | Int64 | First season played professionally |
        | pro_played_last | Int64 | Last season played professionally |
        | mlb_played_first | Int64 | First season played in the major leagues |
        | mlb_played_last | Int64 | Last season played in the major leagues |
        | col_played_first | Int64 | First season played in college |
        | col_played_last | Int64 | Last season played in college |
        | pro_managed_first | Int64 | First season managed professionally |
        | pro_managed_last | Int64 | Last season managed professionally |
        | mlb_managed_first | Int64 | First season managed in the major leagues |
        | mlb_managed_last | Int64 | Last season managed in the major leagues |
        | col_managed_first | Int64 | First season managed in college |
        | col_managed_last | Int64 | Last season managed in college |
        | pro_umpired_first | Int64 | First season umpired professionally |
        | pro_umpired_last | Int64 | Last season umpired professionally |
        | mlb_umpired_first | Int64 | First season umpired in the major leagues |
        | mlb_umpired_last | Int64 | Last season umpired in the major leagues |

    Raises:
        NoDataError: a shard answered 404 (the register moved or renamed its files).
        AssetFetchError: a shard fetch failed (429, 5xx, a dropped connection) or returned
            something other than CSV. A partial register is never returned.
        ValueError: a shard answered 400 / 422.

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_chadwick_register
            people = load_mlb_chadwick_register()

        MLBAM to Baseball-Reference / FanGraphs / Retrosheet ids for major leaguers::

            import polars as pl
            mlb_ids = (
                load_mlb_chadwick_register()
                .filter(pl.col("key_mlbam").is_not_null() & pl.col("mlb_played_first").is_not_null())
                .select("key_mlbam", "key_bbref", "key_fangraphs", "key_retro", "name_first", "name_last")
            )

    See Also:
        * `Chadwick register`_ -- the upstream register and its license
        * `baseballr`_ -- R sibling package (``chadwick_player_lu()`` reads the same shards)

        .. _Chadwick register: https://github.com/chadwickbureau/register
        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    frames = [_fetch_csv(CHADWICK_REGISTER_PEOPLE_URL.format(shard=shard), infer_schema_length=0) for shard in _SHARDS]
    out = _cast_ids_int64(pl.concat(frames, how="vertical"), list(_INT_COLUMNS))
    refused = [c for c in _INT_COLUMNS if c in out.columns and out.schema[c] != pl.Int64]
    if refused:
        warnings.warn(
            f"load_mlb_chadwick_register: columns {refused} hold values that are not integers; kept as text",
            SchemaDriftWarning,
            stacklevel=2,
        )
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out


def _register_table(name: str, ints: tuple[str, ...] = ()) -> pl.DataFrame:
    fn = f"load_mlb_chadwick_{name}"
    out = _cast_ids_int64(_fetch_csv(CHADWICK_REGISTER_URL.format(name=name), infer_schema_length=0), list(ints))
    refused = [c for c in ints if c in out.columns and out.schema[c] != pl.Int64]
    if refused:
        warnings.warn(
            f"{fn}: columns {refused} hold values that are not integers; kept as text",
            SchemaDriftWarning,
            stacklevel=3,
        )
    return out


def load_mlb_chadwick_countries(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load the Chadwick register's country code table.

    License: ODC-By 1.0; credit the Chadwick Baseball Bureau when you redistribute derived data.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per country.

        | col_name | type | description |
        |:---|:---|:---|
        | key_iso_alpha2 | Utf8 | Two-letter ISO 3166 country code. |
        | key_iso_alpha3 | Utf8 | Three-letter ISO 3166 country code. |
        | key_ioc | Utf8 | International Olympic Committee country code. |
        | key_fifa | Utf8 | FIFA country code. |
        | name_full_en | Utf8 | Country's name in English. |

    Raises:
        NoDataError: the file answered 404 (the register moved or renamed it).
        AssetFetchError: the fetch failed (429, 5xx, a dropped connection) or returned something other than CSV.
        ValueError: the file answered 400 / 422.

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_chadwick_countries
            countries = load_mlb_chadwick_countries()

        One code to another::

            countries.select("key_ioc", "key_fifa", "name_full_en")

    See Also:
        * `Chadwick register`_ -- the upstream register and its license

    .. _Chadwick register: https://github.com/chadwickbureau/register
    """
    out = _register_table("countries")
    return _as_pandas(out) if return_as_pandas else out


def load_mlb_chadwick_links(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load the Chadwick register's ids at sites outside its main table.

    License: ODC-By 1.0; credit the Chadwick Baseball Bureau when you redistribute derived data.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per person and site. A person can have several rows for a site.

        | col_name | type | description |
        |:---|:---|:---|
        | key_person | Utf8 | Register person key (key_person in load_mlb_chadwick_register). |
        | source | Utf8 | Site the id is for: tsncards (The Sporting News contract cards) or findagrave. |
        | value | Utf8 | The person's id on that site, as text. |

    Raises:
        NoDataError: the file answered 404 (the register moved or renamed it).
        AssetFetchError: the fetch failed (429, 5xx, a dropped connection) or returned something other than CSV.
        ValueError: the file answered 400 / 422.

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_chadwick_links
            links = load_mlb_chadwick_links()

        Contract cards at The Sporting News::

            import polars as pl
            cards = links.filter(pl.col("source") == "tsncards")

    See Also:
        * `Chadwick register`_ -- the upstream register and its license

    .. _Chadwick register: https://github.com/chadwickbureau/register
    """
    # Eight rows name the site tsncardS.
    out = _register_table("links").with_columns(pl.col("source").str.to_lowercase())
    return _as_pandas(out) if return_as_pandas else out


def load_mlb_chadwick_names(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load the Chadwick register's table of other names people have gone by.

    License: ODC-By 1.0; credit the Chadwick Baseball Bureau when you redistribute derived data.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per person and other name: birth names, legal changes, aliases and spellings.

        | col_name | type | description |
        |:---|:---|:---|
        | key_person | Utf8 | Register person key (key_person in load_mlb_chadwick_register). |
        | name_last | Utf8 | Person's last name in the register. |
        | name_first | Utf8 | Person's first name in the register. |
        | name_given | Utf8 | Person's given name in the register. |
        | birth_year | Int64 | Person's birth year. |
        | birth_month | Int64 | Person's birth month. |
        | birth_day | Int64 | Person's birth day. |
        | altname_type | Utf8 | Kind of other name: alias, alt-spelling, birth, legal or anglicized. |
        | altname_lang | Utf8 | Language code of the other name. |
        | altname_last | Utf8 | Last name in the other form. |
        | altname_first | Utf8 | First name in the other form. |
        | altname_given | Utf8 | Given name in the other form. |
        | altname_matrilineal | Utf8 | Mother's family name in the other form. |
        | altname_nick | Utf8 | Nickname in the other form. |
        | altname_date_start | Utf8 | Date the name came into use, as text. |
        | altname_date_end | Utf8 | Date the name went out of use, as text. |

    Raises:
        NoDataError: the file answered 404 (the register moved or renamed it).
        AssetFetchError: the fetch failed (429, 5xx, a dropped connection) or returned something other than CSV.
        ValueError: the file answered 400 / 422.

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_chadwick_names
            names = load_mlb_chadwick_names()

        Everyone who played under an alias::

            import polars as pl
            names.filter(pl.col("altname_type") == "alias")

    See Also:
        * `Chadwick register`_ -- the upstream register and its license

    .. _Chadwick register: https://github.com/chadwickbureau/register
    """
    out = _register_table("names", ("birth_year", "birth_month", "birth_day"))
    return _as_pandas(out) if return_as_pandas else out


_LOOKUP_COLUMNS = (
    "name_first",
    "name_last",
    "name_given",
    "name_suffix",
    "name_nick",
    "birth_year",
    "mlb_played_first",
    "mlb_played_last",
    "key_mlbam",
    "key_retro",
    "key_bbref",
    "key_fangraphs",
)
# A person with any of these has a major league record; the register's other half million do not.
_MLB_COLUMNS = ("key_retro", "key_bbref", "key_fangraphs", "mlb_played_first", "mlb_played_last")
_KEY_TYPES = ("mlbam", "retro", "bbref", "fangraphs")


def _people(register: pl.DataFrame | None, mlb_only: bool) -> pl.DataFrame:
    """The register reduced to the lookup columns, reading it when the caller has none."""
    people = load_mlb_chadwick_register() if register is None else register
    assert isinstance(people, pl.DataFrame)
    people = people.select(_LOOKUP_COLUMNS)
    return people.filter(pl.any_horizontal(pl.col(_MLB_COLUMNS).is_not_null())) if mlb_only else people


def _folded(name: str | None, ignore_accents: bool) -> str:
    """A name in the form names are compared in: lower case, without accents when asked."""
    text = (name or "").strip().lower()
    if ignore_accents:
        text = "".join(c for c in unicodedata.normalize("NFD", text) if unicodedata.category(c) != "Mn")
    return text


def mlb_playerid_lookup(
    last: str | None = None,
    first: str | None = None,
    *,
    players: Sequence[tuple[str, str | None]] | None = None,
    fuzzy: bool = False,
    ignore_accents: bool = False,
    mlb_only: bool = True,
    register: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Find players' ids (MLBAM, Retrosheet, Baseball-Reference, FanGraphs) from their names.

    Names are matched whole and without regard to case, against the Chadwick Baseball Bureau
    register. baseballr's ``playerid_lookup()`` matches part of a name (``"Trout"`` also finds
    ``"Troutman"``); this one does not.

    Args:
        last (str): Last name. Leave it out when ``players`` is given.
        first (str): First name as commonly used (``"Mike"``, not ``"Michael"``). Without it, every
            player with the last name is returned.
        players (Sequence[tuple[str, str | None]]): Several ``(last, first)`` pairs to look up in one
            call, in place of ``last`` and ``first``. Rows come back in the order of the pairs.
        fuzzy (bool): When a name matches nobody, return the 5 most similar names instead.
        ignore_accents (bool): Treat accented letters as plain ones, so ``"Acuna"`` finds ``"Acuña"``.
        mlb_only (bool): Search only people with a major league record (default). False searches the
            whole register: minor leaguers, foreign leagues, umpires and college players too.
        register (pl.DataFrame): A register from ``load_mlb_chadwick_register`` to search. Without
            it the register is downloaded on every call, so pass one when making many lookups.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per matching player; no rows when nobody matches.

        | col_name | type | description |
        |:---|:---|:---|
        | name_first | Utf8 | First name (as commonly used) |
        | name_last | Utf8 | Last name |
        | name_given | Utf8 | Given (full first and middle) name |
        | name_suffix | Utf8 | Name suffix (Jr., III, ...) |
        | name_nick | Utf8 | Nickname |
        | birth_year | Int64 | Birth year |
        | mlb_played_first | Int64 | First season played in the major leagues |
        | mlb_played_last | Int64 | Last season played in the major leagues |
        | key_mlbam | Int64 | MLB Advanced Media (MLB Stats API / Statcast) person id |
        | key_retro | Utf8 | Retrosheet person id |
        | key_bbref | Utf8 | Baseball-Reference major-league player id |
        | key_fangraphs | Int64 | FanGraphs player id |

    Raises:
        ValueError: neither or both of ``last`` and ``players`` were given.
        NoDataError: the register moved or renamed its files.
        AssetFetchError: the register could not be read.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_playerid_lookup
            mlb_playerid_lookup("Trout", "Mike")

        Several players from one download::

            from sportsdataverse.mlb import load_mlb_chadwick_register
            people = load_mlb_chadwick_register()
            mlb_playerid_lookup(players=[("Trout", "Mike"), ("Judge", "Aaron")], register=people)

        A misspelled name::

            mlb_playerid_lookup("Yastremski", "Carl", fuzzy=True)

    See Also:
        * `baseballr`_ -- the R package's ``playerid_lookup()``
        * `Chadwick register`_ -- the source, ODC-By 1.0

    .. _baseballr: https://baseballr.sportsdataverse.org
    .. _Chadwick register: https://github.com/chadwickbureau/register
    """
    if (last is None) == (players is None):
        raise ValueError("Give either last (and first) or players, not both and not neither.")
    wanted = list(players) if players is not None else [(str(last), first)]
    people = _people(register, mlb_only)
    folded = people.select("name_last", "name_first")
    lasts = [_folded(name, ignore_accents) for name in folded["name_last"]]
    firsts = [_folded(name, ignore_accents) for name in folded["name_first"]]

    rows: list[int] = []
    for want_last, want_first in wanted:
        by_last, by_first = _folded(want_last, ignore_accents), _folded(want_first, ignore_accents)
        if not by_last or (want_first is not None and not by_first):
            continue
        found = [i for i, name in enumerate(lasts) if name == by_last and (want_first is None or firsts[i] == by_first)]
        if not found and fuzzy:
            full = [f"{f} {n}".strip() for f, n in zip(firsts, lasts, strict=True)]
            closest = get_close_matches(f"{by_first} {by_last}".strip(), sorted(set(full) - {""}), n=5, cutoff=0)
            found = [i for name in closest for i, candidate in enumerate(full) if candidate == name]
        rows.extend(found)
    out = people[rows] if rows else people.clear()
    return _as_pandas(out) if return_as_pandas else out


def mlb_playerid_reverse_lookup(
    player_ids: Iterable[int | str] | int | str,
    key_type: str = "mlbam",
    *,
    register: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Find players' names and other ids from one provider's ids.

    Args:
        player_ids (Iterable[int | str] | int | str): One id or several.
        key_type (str): Whose ids they are: ``"mlbam"`` (MLB Stats API and Statcast, the default),
            ``"retro"``, ``"bbref"``, ``"fangraphs"``, or ``"any"`` to look in all four. An MLBAM and
            a FanGraphs id can be the same number, so ``"any"`` can return two people for one id.
        register (pl.DataFrame): A register from ``load_mlb_chadwick_register`` to search. Without
            it the register is downloaded on every call, so pass one when making many lookups.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per person found, in register order; an unknown id adds no row.

        | col_name | type | description |
        |:---|:---|:---|
        | name_first | Utf8 | First name (as commonly used) |
        | name_last | Utf8 | Last name |
        | name_given | Utf8 | Given (full first and middle) name |
        | name_suffix | Utf8 | Name suffix (Jr., III, ...) |
        | name_nick | Utf8 | Nickname |
        | birth_year | Int64 | Birth year |
        | mlb_played_first | Int64 | First season played in the major leagues |
        | mlb_played_last | Int64 | Last season played in the major leagues |
        | key_mlbam | Int64 | MLB Advanced Media (MLB Stats API / Statcast) person id |
        | key_retro | Utf8 | Retrosheet person id |
        | key_bbref | Utf8 | Baseball-Reference major-league player id |
        | key_fangraphs | Int64 | FanGraphs player id |

    Raises:
        ValueError: ``key_type`` is not one of the names above.
        NoDataError: the register moved or renamed its files.
        AssetFetchError: the register could not be read.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_playerid_reverse_lookup
            mlb_playerid_reverse_lookup([545361, 592450])

        From Retrosheet ids::

            mlb_playerid_reverse_lookup(["troum001", "judga001"], key_type="retro")

    See Also:
        * `baseballr`_ -- the R package's ``playername_lookup()``
        * `Chadwick register`_ -- the source, ODC-By 1.0

    .. _baseballr: https://baseballr.sportsdataverse.org
    .. _Chadwick register: https://github.com/chadwickbureau/register
    """
    if key_type not in (*_KEY_TYPES, "any"):
        raise ValueError(f"key_type must be one of {(*_KEY_TYPES, 'any')}, not {key_type!r}")
    # Compared as text, so an id works as a number or a string whatever the column's type. pandas turns an
    # id column with a gap into floats: 545361.0 is 545361.
    # One id can also be a numpy scalar, so anything that is not a collection is a single id.
    several = isinstance(player_ids, Iterable) and not isinstance(player_ids, str)
    ids = [
        str(int(i)) if isinstance(i, float) and i.is_integer() else str(i)
        for i in (cast("Iterable[int | str]", player_ids) if several else [player_ids])
        if i is not None and str(i).strip()
    ]
    people = _people(register, mlb_only=False)
    keys = [f"key_{k}" for k in (_KEY_TYPES if key_type == "any" else (key_type,))]
    out = people.filter(pl.any_horizontal(pl.col(k).cast(pl.Utf8).is_in(ids) for k in keys))
    return _as_pandas(out) if return_as_pandas else out
