"""Search public SportsDataverse callables by league, provider or name, and read what their columns mean.

Use a flat league prefix even when the module is nested. For example,
``list_functions("epl", search="roster")`` searches the soccer.epl package.
Omit the league to group matching names by prefix. Cross-league helpers
exposed only at the package root are outside this index.
"""

from __future__ import annotations

import difflib
import importlib
import sys
from collections.abc import Callable
from types import ModuleType
from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._codegen_runtime import _read_release_parquet, cli_warn

if TYPE_CHECKING:
    import pandas as pd

# Every documented league: its prefix (the dict key and the ``league=`` value) -> its module under
# ``sportsdataverse``. Written by tools/codegen/generate.py from the league registry the docs site reads
# (docs/src/data/leagues.json); edit the registry, never this table.
# BEGIN generated: league homes
_LEAGUES: dict[str, str] = {
    "cfb": "cfb",
    "nfl": "nfl",
    "ufl": "football.ufl",
    "xfl": "football.xfl",
    "cfl": "football.cfl",
    "nba": "nba",
    "wnba": "wnba",
    "nbagl": "nbagl",
    "nbl": "basketball.nbl",
    "fiba": "basketball.fiba",
    "olympics_mbk": "basketball.olympics_mbk",
    "olympics_wbk": "basketball.olympics_wbk",
    "nbasl_lv": "basketball.nbasl_lv",
    "nbasl_ut": "basketball.nbasl_ut",
    "nbasl_ca": "basketball.nbasl_ca",
    "nbasl_sac": "basketball.nbasl_sac",
    "nbasl_orl": "basketball.nbasl_orl",
    "nbasl_gs": "basketball.nbasl_gs",
    "mbb": "mbb",
    "wbb": "wbb",
    "unrivaled": "basketball.unrivaled",
    "euroleague": "basketball.euroleague",
    "fiba_hub": "basketball.fiba_hub",
    "genius": "basketball.genius",
    "atrium": "basketball.atrium",
    "nbl_au": "basketball.nbl_au",
    "feb": "basketball.feb",
    "scb": "basketball.scb",
    "lba": "basketball.lba",
    "acb": "basketball.acb",
    "ibba": "basketball.ibba",
    "wjbl": "basketball.wjbl",
    "vtb": "basketball.vtb",
    "kbl": "basketball.kbl",
    "bleague": "basketball.bleague",
    "kls": "basketball.kls",
    "kzs": "basketball.kzs",
    "lkl": "basketball.lkl",
    "tbf": "basketball.tbf",
    "cebl": "basketball.cebl",
    "aba": "basketball.aba",
    "cibacopa": "basketball.cibacopa",
    "plk": "basketball.plk",
    "hunbasket": "basketball.hunbasket",
    "proa": "basketball.proa",
    "lnp": "basketball.lnp",
    "laliganacional": "basketball.laliganacional",
    "easl": "basketball.easl",
    "bnxt": "basketball.bnxt",
    "tpbl": "basketball.tpbl",
    "plg": "basketball.plg",
    "cba": "basketball.cba",
    "dbl": "basketball.dbl",
    "nhl": "nhl",
    "mch": "hockey.mch",
    "wch": "hockey.wch",
    "pwhl": "pwhl",
    "ahl": "hockey.ahl",
    "ohl": "hockey.ohl",
    "whl": "hockey.whl",
    "qmjhl": "hockey.qmjhl",
    "echl": "hockey.echl",
    "sphl": "hockey.sphl",
    "chl": "hockey.chl",
    "ushl": "hockey.ushl",
    "bchl": "hockey.bchl",
    "ajhl": "hockey.ajhl",
    "sjhl": "hockey.sjhl",
    "ojhl": "hockey.ojhl",
    "cchl": "hockey.cchl",
    "gojhl": "hockey.gojhl",
    "mhl": "hockey.mhl",
    "nojhl": "hockey.nojhl",
    "vijhl": "hockey.vijhl",
    "kijhl": "hockey.kijhl",
    "mjhl": "hockey.mjhl",
    "sihf": "hockey.sihf",
    "del": "hockey.del_",
    "icehl": "hockey.icehl",
    "eihl": "hockey.eihl",
    "metal": "hockey.metal",
    "elh": "hockey.elh",
    "liiga": "hockey.liiga",
    "shl": "hockey.shl",
    "ha": "hockey.ha",
    "nl": "hockey.nl",
    "magnus": "hockey.magnus",
    "khl": "hockey.khl",
    "vhl": "hockey.vhl",
    "mlb": "mlb",
    "college_baseball": "baseball.college_baseball",
    "college_softball": "baseball.college_softball",
    "wpbl": "baseball.wpbl",
    "ausl": "baseball.ausl",
    "soccer": "soccer",
    "epl": "soccer.epl",
    "laliga": "soccer.laliga",
    "bundesliga": "soccer.bundesliga",
    "seriea": "soccer.seriea",
    "ligue1": "soccer.ligue1",
    "mls": "soccer.mls",
    "ligamx": "soccer.ligamx",
    "ucl": "soccer.ucl",
    "uel": "soccer.uel",
    "nwsl": "soccer.nwsl",
    "wwc": "soccer.wwc",
    "wc": "soccer.wc",
    "cricket": "cricket",
    "lacrosse": "lacrosse",
    "golf": "golf",
    "tennis": "tennis",
    "racing": "racing",
    "mma": "mma",
    "rugby": "rugby",
    "rugby_league": "rugby_league",
    "australian_football": "australian_football",
    "volleyball": "volleyball",
    "water_polo": "water_polo",
    "field_hockey": "field_hockey",
    "odds": "odds",
    "cbs": "providers.cbs",
    "yahoo": "providers.yahoo",
    "fox": "providers.fox",
    "f1": "f1",
    "espn_content": "providers.espn_content",
    "espn_fantasy": "providers.espn_fantasy",
    "thesportsdb": "providers.thesportsdb",
    "boxing": "boxing",
    "champion_data": "providers.champion_data",
    "ncaa_gql": "providers.ncaa_gql",
    "myfantasyleague": "providers.myfantasyleague",
    "fleaflicker": "providers.fleaflicker",
    "sumo": "sumo",
    "ultimate": "ultimate",
    "aquatics": "aquatics",
}
# END generated: league homes

# Kept for callers that read the old name: flat leaf -> dotted import path.
_LEAF_TO_DOTTED = _LEAGUES


def _is_reexport(name: str, obj: object) -> bool:
    """Identify external imports by identity, preserving SDV partials and type aliases.

    A partial reports functools as its module, but functools does not define
    pwhl_xg. In contrast, a leaked typing.Any is exactly typing's own Any.
    """
    module = getattr(obj, "__module__", "") or ""
    return not module.startswith("sportsdataverse") and getattr(sys.modules.get(module), name, None) is obj


def _league_callables(leaf: str) -> dict[str, Callable[..., object]]:
    """Resolve discovery names and their implementations for both user search and the docs index."""
    try:
        dotted = _LEAGUES[leaf]
    except KeyError:
        raise ValueError(f"Unknown league {leaf!r}. Choose one of {sorted(_LEAGUES)}.") from None

    mod = importlib.import_module(f"sportsdataverse.{dotted}")
    functions = {}
    for name in dir(mod):
        if name.startswith("_"):
            continue
        obj = getattr(mod, name)
        if callable(obj) and not _is_reexport(name, obj):
            functions[name] = obj

    # Stats wrappers are public in their own submodule. Prefer the league's
    # binding if a name is also available directly on the league package.
    stats = getattr(mod, f"{leaf}_stats", None)
    if isinstance(stats, ModuleType):
        for name in getattr(stats, "__all__", ()):
            obj = getattr(stats, name, None)
            if callable(obj):
                functions.setdefault(name, obj)
    return functions


@overload
def list_functions(
    league: None = None, *, search: str | None = None, parsers_only: bool = False, wrappers_only: bool = False
) -> dict[str, list[str]]: ...


@overload
def list_functions(
    league: str, *, search: str | None = None, parsers_only: bool = False, wrappers_only: bool = False
) -> list[str]: ...


def list_functions(
    league: str | None = None,
    *,
    search: str | None = None,
    parsers_only: bool = False,
    wrappers_only: bool = False,
) -> dict[str, list[str]] | list[str]:
    """List public SportsDataverse callables by league or provider.

    The NBA, WNBA and G League lists include wrappers in the league's stats
    submodule. For example, access ``nbagl_stats_leaguedashplayerstats`` through
    ``sportsdataverse.nbagl.nbagl_stats``. Imported dependencies are excluded.

    Args:
        league: League prefix, as the docs site names it (``"nba"``, ``"ufl"``,
            ``"epl"``, ``"liiga"``, ``"euroleague"``, ...). When given,
            returns a flat list of function names for that league.
            With no league, returns a dict keyed by league.
        search: Case-insensitive substring to filter function names.
            ``search="roster"`` matches every ``*_roster`` / ``roster_*``
            / ``parse_*_roster`` function across leagues.
        parsers_only: If ``True``, restrict the result to ``parse_*``
            callables.
        wrappers_only: If ``True``, exclude ``parse_*`` callables.

    Returns:
        Dict (no league) or list (one league) of function names.
        Names are sorted alphabetically within each league.

    Examples::

        list_functions("nba", search="game_team_leaders")
        list_functions(search="roster")
        list_functions("mlb", parsers_only=True)
    """
    if parsers_only and wrappers_only:
        raise ValueError("parsers_only and wrappers_only are mutually exclusive")

    needle = (search or "").strip().lower()

    def matches(leaf: str) -> list[str]:
        names = sorted(_league_callables(leaf))
        if needle:
            names = [n for n in names if needle in n.lower()]
        if parsers_only:
            return [n for n in names if n.startswith("parse_")]
        if wrappers_only:
            return [n for n in names if not n.startswith("parse_")]
        return names

    if league is not None:
        return matches(league.strip().lower())
    return {leaf: names for leaf in _LEAGUES if (names := matches(leaf))}


@overload
def function_count(league: None = None) -> dict[str, int]: ...


@overload
def function_count(league: str) -> int: ...


def function_count(league: str | None = None) -> dict[str, int] | int:
    """Count the public callables returned by ``list_functions`` for each league or provider.

    Examples::

        counts = function_count()
        sorted(counts, key=counts.__getitem__, reverse=True)[:3]  # the three largest leagues

        function_count(league="nbagl")  # ESPN wrappers + engine helpers + nbagl_stats

    Args:
        league: A league prefix (``"mlb"``); ``None`` counts every league.

    Returns:
        dict[str, int] | int: ``{league: count}`` for every league, or the one league's count
            when ``league`` is given.
    """
    if league is not None:
        return len(list_functions(league))
    return {lg: len(names) for lg, names in list_functions().items()}


# Built by tools/codegen/build_docs_index.py and uploaded by .github/workflows/docs-index.yml.
_FIELD_DESCRIPTIONS_URL = (
    "https://github.com/sportsdataverse/sportsdataverse-py/releases/download/docs-index/field_descriptions.parquet"
)
_FIELD_DESCRIPTIONS_SCHEMA: dict[str, pl.DataType] = {
    "function": pl.String(),
    "kind": pl.String(),
    "league": pl.String(),
    "section": pl.String(),
    "field": pl.String(),
    "data_type": pl.String(),
    "description": pl.String(),
}


def _only(df: pl.DataFrame, column: str, value: str) -> pl.DataFrame:
    """The rows whose ``column`` is ``value``; an unknown value raises and names the closest ones."""
    out = df.filter(pl.col(column) == value)
    if out.is_empty():
        close = difflib.get_close_matches(value, df[column].drop_nulls().unique().sort().to_list(), n=3)
        hint = f" Closest: {', '.join(close)}." if close else ""
        raise ValueError(f"No documented columns for {column} {value!r}.{hint}")
    return out


@overload
def load_field_descriptions(
    league: str | None = None, function: str | None = None, *, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_field_descriptions(
    league: str | None = None, function: str | None = None, *, return_as_pandas: Literal[True]
) -> pd.DataFrame: ...


def load_field_descriptions(
    league: str | None = None, function: str | None = None, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load the column descriptions of every documented function, as one table.

    These are the tables under **Returns** on the reference pages: one row per function and column, in the
    order the page lists them. The file follows the main branch, so it can name a function or column newer
    than the version you have installed.

    Args:
        league: League prefix as ``list_functions`` takes it (``"nfl"``, ``"wbb"``, ``"epl"``). ``None``
            keeps every league, and the cross-sport functions, whose ``league`` is null. A function two
            leagues share is listed once, under the first by prefix (``mbb`` for one it shares with ``wbb``).
        function: One function's name (``"load_nfl_pbp"``). ``None`` keeps every function.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per ``function``, ``section`` and ``field``. If the file is not published, an
            empty frame and a warning. ``description`` is null for a column nobody has described yet.

    Raises:
        ValueError: ``league`` or ``function`` has no documented columns. The message names the closest matches.

    Example:
        What the play-by-play columns mean::

            from sportsdataverse import load_field_descriptions

            load_field_descriptions(function="load_nfl_pbp").select("field", "data_type", "description")

        Every WNBA column about rebounds::

            import polars as pl

            wnba = load_field_descriptions("wnba")
            wnba.filter(pl.col("description").str.contains("(?i)rebound")).select("function", "field", "description")
    """
    df = _read_release_parquet(_FIELD_DESCRIPTIONS_URL)
    if df is None:
        cli_warn("load_field_descriptions: no published asset (returning an empty frame)")
        df = pl.DataFrame(schema=_FIELD_DESCRIPTIONS_SCHEMA)
    else:
        df = df if league is None else _only(df, "league", league.lower())
        df = df if function is None else _only(df, "function", function)
    return df.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else df


__all__ = ["function_count", "list_functions", "load_field_descriptions"]
