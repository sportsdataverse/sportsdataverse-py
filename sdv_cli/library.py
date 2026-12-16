"""Phase 2 of the ``sdv`` CLI: the library from the shell.

- ``search``, ``docs`` and ``columns`` read the sdv-docs index (:mod:`sdv_docs`) and never import
  ``sportsdataverse``, so they answer in well under a second once the index is cached.
- ``call`` runs any public function of a league module, with flags built from its own signature and
  docstring; ``load`` runs a release loader season by season with a progress bar.
- ``doctor`` checks the install; ``config`` keeps defaults in a small TOML file.

The commands register on :data:`sdv_cli.commands.app` when this module is imported.
"""

from __future__ import annotations

import ast
import datetime
import importlib
import inspect
import json
import os
import re
import sqlite3
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Annotated, Any, Callable, Dict, List, Literal, Optional

from cyclopts import App, Group, Parameter
from rich.text import Text

from sdv_cli import render
from sdv_cli.commands import _err, _out, _print_json, _state, app
from sdv_cli.emit import FORMATS, Format, emit

_DOCS = Group("Docs (sdv-docs index, no library import)", sort_key=4)
_RUN = Group("Run", sort_key=5)
_SETUP = Group("Setup", sort_key=6)

Kind = Literal["function", "column", "endpoint", "dataset"]
Lang = Literal["python", "r"]

# ---------------------------------------------------------------------------
# Config: a flat TOML file of string values
# ---------------------------------------------------------------------------

STDOUT_FORMATS = ("table", "json", "ndjson", "csv")  # parquet needs --output, so it can't be a default
CONFIG_KEYS = {
    "format": f"default --format for call and load ({', '.join(STDOUT_FORMATS)})",
    "docs_db": "path to a local sdv-docs index (what SDV_DOCS_DB sets; the env var wins)",
}


def config_path() -> Path:
    """Where ``sdv.toml`` lives.

    Returns:
        Path: ``SDV_CONFIG``, else ``%APPDATA%/sportsdataverse/sdv.toml`` on Windows, else
        ``$XDG_CONFIG_HOME`` (or ``~/.config``) ``/sportsdataverse/sdv.toml``.
    """
    env = os.environ.get("SDV_CONFIG")
    if env:
        return Path(env).expanduser()
    if sys.platform == "win32" and os.environ.get("APPDATA"):
        base = Path(os.environ["APPDATA"])
    else:
        base = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    return base / "sportsdataverse" / "sdv.toml"


def _read_config() -> Dict[str, Any]:
    path = config_path()
    if not path.is_file():
        return {}
    import tomllib

    try:
        with path.open("rb") as f:
            return tomllib.load(f)
    except tomllib.TOMLDecodeError as e:
        raise ValueError(f"{path} is not valid TOML: {e}") from e


def load_config() -> Dict[str, str]:
    """The saved settings that ``sdv`` uses (unknown keys in the file are ignored).

    Returns:
        dict: Setting name to value, for the keys in ``CONFIG_KEYS`` that the file sets.

    Raises:
        ValueError: The file is not valid TOML.
    """
    return {k: str(v) for k, v in _read_config().items() if k in CONFIG_KEYS}


def _toml_value(key: str, value: Any) -> str:
    # A json.dumps string is a valid TOML basic string; ensure_ascii=False avoids surrogate-pair escapes.
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    raise ValueError(f"{config_path()} holds a {type(value).__name__} under {key!r}; edit that file by hand")


def _save_config(changes: Dict[str, Optional[str]]) -> Path:
    """Apply ``changes`` (``None`` removes a key), keeping every other key and its type."""
    values: Dict[str, Any] = dict(_read_config())
    for key, value in changes.items():
        if value is None:
            values.pop(key, None)
        else:
            values[key] = value
    body = "".join(f"{k} = {_toml_value(k, v)}\n" for k, v in sorted(values.items()))
    path = config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8", newline="\n")
    return path


def _output_format(explicit: Optional[str], output: Optional[Path]) -> Format:
    """The format to write, checked against ``output`` BEFORE any data is fetched.

    An explicit ``--format`` wins over the global ``--json``; then ``--json``; then the saved default.
    """
    fmt = explicit or ("json" if _state["json"] else None) or load_config().get("format") or "table"
    if fmt not in FORMATS:
        raise ValueError(f"format {fmt!r} is not one of {', '.join(FORMATS)} (check `sdv config show`)")
    if fmt == "parquet" and output is None:
        raise ValueError("--format parquet needs --output PATH")
    if fmt == "table" and output is not None:
        raise ValueError("--output needs --format csv, json, ndjson or parquet")
    if output is not None:
        if output.is_dir():
            raise ValueError(f"--output {output} is a folder; give a file path")
        parent = output.parent if str(output.parent) else Path(".")
        if not parent.is_dir():
            raise ValueError(f"--output {output}: folder {parent} does not exist")
    return fmt  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Docs: sdv-docs index
# ---------------------------------------------------------------------------


def _index() -> Any:
    from sdv_docs.index import Index, IndexUnavailable, cache_dir, locate
    from sdv_docs.schema import ASSET

    db = load_config().get("docs_db")
    if db and not os.environ.get("SDV_DOCS_DB"):
        os.environ["SDV_DOCS_DB"] = db
    if not os.environ.get("SDV_DOCS_DB") and not (cache_dir() / ASSET).is_file():
        _err.print("[dim]sdv: downloading the sdv-docs index (first run, about 25 MB)[/dim]")
    try:
        ix = Index(locate())
    except IndexUnavailable as e:
        raise RuntimeError(f"the sdv-docs index is unavailable: {e}") from e
    try:
        ix.meta()  # a file that is not an sdv-docs index fails here, not mid-command
    except sqlite3.Error as e:
        ix.close()
        raise RuntimeError(f"the sdv-docs index can't be read ({e}); delete it or fix SDV_DOCS_DB") from e
    return ix


def _index_if_present() -> Any:
    """The index when it is already on disk; never downloads (``call`` uses it only to type flags)."""
    from sdv_docs.index import cache_dir
    from sdv_docs.schema import ASSET

    db = os.environ.get("SDV_DOCS_DB") or load_config().get("docs_db")
    if not (db and Path(db).expanduser().is_file()) and not (cache_dir() / ASSET).is_file():
        return None
    return _index()


def _rows(rows: Any) -> List[Dict[str, Any]]:
    return [dict(r) for r in rows]


@app.command(name="search", group=_DOCS)
def search(
    *query: str,
    kind: Annotated[Optional[Kind], Parameter(name=["--kind", "-k"])] = None,
    league: Annotated[Optional[str], Parameter(name=["--league", "-l"])] = None,
    lang: Optional[Lang] = None,
    limit: int = 15,
) -> int:
    """Full-text search over every function, returned column, API endpoint and release dataset.

    Args:
        query: Words to find, e.g. 'shot chart' or 'expected points'.
        kind: Only one kind of hit.
        league: Only one league, e.g. nba or cfb.
        lang: Only Python (sportsdataverse) or R (hoopR, cfbfastR, ...) functions.
        limit: Most hits to show.
    """
    words = " ".join(query)
    if not words.strip():
        raise ValueError("search needs at least one word")
    if limit < 1:
        raise ValueError("--limit must be at least 1")
    with _index() as ix:
        hits = ix.search(words, kind=kind, league=league, lang=lang, limit=limit)
    if _state["json"]:
        _print_json(_rows(hits))
    elif not hits:
        _err.print(render.miss("index entry", words, []))
    else:
        _out.print(render.search_hits(hits, words, hits.op))
    return 0 if hits else 1


@app.command(name="docs", group=_DOCS)
def docs(function: str, *, lang: Optional[Lang] = None) -> int:
    """A function's signature, parameters, returns table and R equivalents.

    Args:
        function: Function name, e.g. load_nfl_pbp, or package::name for R (hoopR::load_nba_pbp).
        lang: Python or R, when both have the name.
    """
    with _index() as ix:
        fns = ix.functions(function, lang=lang)
        if not fns:
            names = ix.names("functions")
            hint = ix.search(function, kind="function", limit=3)
            near = [h["name"] for h in hint if h["name"] in names]
            if _state["json"]:
                _print_json([])
            else:
                _err.print(render.miss("function", function, near))
            return 1
        docs_: List[Dict[str, Any]] = [
            {
                "function": dict(fn),
                "params": _rows(ix.params(fn["name"])) if fn["lang"] == "python" else [],
                "columns": _rows(ix.columns(fn["name"])) if fn["lang"] == "python" else [],
                "equivalents": _rows(ix.equivalents(fn["name"])),
            }
            for fn in fns
        ]
    if _state["json"]:
        _print_json(docs_)
    else:
        for d in docs_:
            _out.print(render.function_doc(d["function"], d["params"], d["columns"], d["equivalents"]))
    return 0


@app.command(name="columns", group=_DOCS)
def columns(
    column: str,
    *,
    league: Annotated[Optional[str], Parameter(name=["--league", "-l"])] = None,
    function: Optional[str] = None,
    limit: int = 50,
) -> int:
    """Which functions return a column with this exact name, with its type and description.

    Args:
        column: Column name, e.g. epa or game_id (case-insensitive).
        league: Only one league.
        function: Only one function.
        limit: Most rows to show.
    """
    with _index() as ix:
        rows = _rows(ix.columns_named(column, league=league, function=function, limit=limit))
    if _state["json"]:
        _print_json(rows)
    elif not rows:
        _err.print(render.miss("returned column", column, []))
    else:
        _out.print(render.column_hits(rows, column))
    return 0 if rows else 1


# ---------------------------------------------------------------------------
# call: any league function, flags from its signature
# ---------------------------------------------------------------------------

_HIDDEN = {"return_as_pandas"}
_INT_LIST = re.compile(r"(?:list|iterable|sequence)\[int\]")


def cli_type(name: str, annotation: Any, indexed: Optional[str]) -> Any:
    """The type the shell can supply for a parameter, or ``None`` when it can't (a DataFrame, say).

    Ids typed ``int | str`` come through as strings: the library accepts both.

    Args:
        name: The parameter's name (``seasons`` is always a list of ints).
        annotation: The function's own annotation: a string under ``from __future__ import annotations``,
            a type or typing object, or ``inspect.Parameter.empty``.
        indexed: The type the sdv-docs index recorded from the docstring, used when there is no annotation.

    Returns:
        The type for cyclopts (``int``, ``float``, ``bool``, ``str``, ``List[int]``, ``List[str]``), or
        ``None`` when the shell can't supply it.
    """
    if annotation is inspect.Parameter.empty:
        text = indexed or ""
    elif isinstance(annotation, str):
        text = annotation
    elif isinstance(annotation, type):
        text = annotation.__name__
    else:  # typing.Optional[int], list[int], int | None ...
        text = str(annotation)
    raw = re.sub(r"\s+", "", text.strip().strip("'\"")).replace("typing.", "")
    raw = re.sub(r"^Optional\[(.*)\]$", r"\1", raw)
    raw = re.sub(r"\|None$|^None\|", "", raw)
    literal = re.fullmatch(r"Literal\[(.*)\]", raw)
    if literal:  # keep the choices' case: they are values, not type names
        try:
            choices = ast.literal_eval(f"({literal.group(1)},)")
        except (ValueError, SyntaxError):
            return None
        return Literal.__getitem__(tuple(choices))
    s = raw.lower()
    if _INT_LIST.search(s) or (name == "seasons" and s in ("", "list", "int|list", "int|str|list")):
        return List[int]  # ponytail: seasons is untyped in ~300 loaders; by name it is always list[int]
    if re.search(r"(?:list|sequence)\[str\]", s):
        return List[str]
    return {
        "int": int,
        "float": float,
        "bool": bool,
        "str": str,
        "union[int,str]": str,
        "int|str": str,
        "str|int": str,
        "date": datetime.date,
        "datetime.date": datetime.date,
        "_choice": str,  # sdv's alias for a str choice; the library validates it
        "": str,
    }.get(s)


def _cli_signature(fn: Callable[..., Any], indexed: Dict[str, Optional[str]]) -> inspect.Signature:
    params = []
    for p in inspect.signature(fn).parameters.values():
        if p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD) or p.name in _HIDDEN:
            continue
        t = cli_type(p.name, p.annotation, indexed.get(p.name))
        untyped = p.annotation is p.empty and not indexed.get(p.name)
        if t is str and untyped and type(p.default) in (int, float, bool):
            t = type(p.default)  # untyped `limit=500`: the default says int
        elif untyped and p.default is p.empty and p.name != "seasons":
            t = None  # an untyped required parameter is usually a frame (calculate_epa(df)): don't guess str
        if t is None:
            if p.default is p.empty:
                raise ValueError(
                    f"{fn.__name__}: parameter {p.name!r} ({'untyped' if p.annotation is p.empty else p.annotation}) "
                    "can't be given from the shell; "
                    "call it from Python"
                )
            continue  # optional and not shell-typed: keep the library default
        kind = p.KEYWORD_ONLY if p.kind == p.KEYWORD_ONLY else p.POSITIONAL_OR_KEYWORD
        params.append(p.replace(annotation=t, kind=kind))
    return inspect.Signature(params)


def cli_wrapper(fn: Callable[..., Any], indexed: Optional[Dict[str, Optional[str]]] = None) -> Callable[..., Any]:
    """``fn`` behind a signature cyclopts can parse: shell-typed annotations, docstring kept for help.

    ``return_as_pandas``, ``*args`` and ``**kwargs`` are dropped; an optional parameter the shell can't
    type keeps the library default.

    Args:
        fn: A public sportsdataverse function.
        indexed: Parameter name to the docs index's type, for untyped parameters.

    Returns:
        A callable with the same name and docstring that calls ``fn`` with the parsed arguments.

    Raises:
        ValueError: A required parameter can't be given from the shell (it takes a DataFrame, say).
    """
    sig = _cli_signature(fn, indexed or {})

    def wrapper(*args: Any, **kwargs: Any) -> Any:
        bound = sig.bind(*args, **kwargs)
        return fn(**bound.arguments)

    wrapper.__name__ = fn.__name__
    wrapper.__doc__ = fn.__doc__
    wrapper.__signature__ = sig  # type: ignore[attr-defined]
    wrapper.__annotations__ = {p.name: p.annotation for p in sig.parameters.values()}
    return wrapper


def _indexed_types(name: str) -> Dict[str, Optional[str]]:
    try:
        ix = _index_if_present()
    except (RuntimeError, ValueError):
        ix = None
    if ix is None:
        return {}  # no index on disk: the function's own annotations and defaults decide
    with ix:
        if len(ix.functions(name, lang="python")) != 1:
            return {}  # the index keys params by bare name; with two same-name functions they would mix
        return {r["name"]: r["type"] for r in ix.params(name)}


def _pop_option(tokens: List[str], names: tuple[str, ...]) -> Optional[str]:
    for i, tok in enumerate(tokens):
        for name in names:
            if tok == name:
                if i + 1 >= len(tokens) or tokens[i + 1].startswith("-"):
                    raise ValueError(f"{name} needs a value")
                value = tokens[i + 1]
                del tokens[i : i + 2]
                return value
            if tok.startswith(name + "="):
                del tokens[i]
                return tok.split("=", 1)[1]
    return None


def _league_module(league: str) -> Any:
    if not re.fullmatch(r"[a-z0-9_]+", league):
        raise ValueError(f"{league!r} is not a league module name")
    try:
        return importlib.import_module(f"sportsdataverse.{league}")
    except ModuleNotFoundError as e:
        raise ValueError(f"no league module sportsdataverse.{league} (try `sdv function-count`)") from e


_HELP = ("--help", "-h")
# --help after a function name belongs to that function, so `call` has no help flag of its own:
# `sdv call --help` (or bare `sdv call`) prints this command's help from inside call().
call_app = App(
    name="call",
    help="Run any public function of a league module; its flags and help come from its own docstring.",
    group=_RUN,
    help_flags=[],
)
app.command(call_app)


def _public_functions(mod: Any) -> List[str]:
    names = getattr(mod, "__all__", None) or [n for n in dir(mod) if not n.startswith("_")]
    return sorted(
        n
        for n in names
        if inspect.isfunction(getattr(mod, n, None))
        and getattr(getattr(mod, n), "__module__", "").startswith("sportsdataverse")
    )


@call_app.default
def call(
    league: Annotated[Optional[str], Parameter(allow_leading_hyphen=True)] = None,
    function: Annotated[Optional[str], Parameter(allow_leading_hyphen=True)] = None,
    *args: Annotated[str, Parameter(allow_leading_hyphen=True, show=False)],
) -> int:
    """Run any public function of a league module; its flags and help come from its own docstring.

    `sdv call nba` lists the functions; `sdv call nba espn_nba_schedule --help` shows one's flags;
    `sdv call nba espn_nba_schedule --dates 20241225 --format csv` runs it. --format
    takes table, json, ndjson, csv or parquet, and --output PATH saves any of them but table. A function
    that returns several tables takes only table or json.

    Args:
        league: League module, e.g. nba, cfb, nhl, euroleague.
        function: Function name; omit to list the league's functions.
        args: The function's own flags.
    """
    if league is None or league in _HELP:
        call_app.help_print([])
        return 0
    mod = _league_module(league)
    public = _public_functions(mod)
    if function is None or function in _HELP:
        listing = {league: public}
        if _state["json"]:
            _print_json(listing[league])
        else:
            _out.print(render.function_listing(listing, None))
        return 0
    if function not in public:
        from rapidfuzz import process

        near = [m for m, _s, _i in process.extract(function, public, limit=3, score_cutoff=60)]
        _err.print(render.miss(f"{league} function", function, near))
        return 1
    fn = getattr(mod, function)
    from sdv_cli.commands import CALL_HELP

    tokens = ["--help" if t == CALL_HELP else t for t in args]
    own = set(inspect.signature(fn).parameters)
    fmt = None if "format" in own else _pop_option(tokens, ("--format", "-f"))
    output = None if "output" in own else _pop_option(tokens, ("--output", "-o"))
    out_path = Path(output) if output else None
    asked_help = any(t in _HELP for t in tokens)
    out_fmt = "table" if asked_help else _output_format(fmt, out_path)  # check before the request
    sub = App(name=f"sdv call {league}", help_on_error=False, version_flags=[])
    sub.command(cli_wrapper(fn, _indexed_types(function)), name=function)
    result = sub([function, *tokens], result_action="return_value", exit_on_error=False, print_error=True)
    if asked_help:
        return 0
    emit(result, out_fmt, out_path, _out)
    return 0


# ---------------------------------------------------------------------------
# load: release loaders, season by season
# ---------------------------------------------------------------------------


def _dtype_drift(frames: List[Any], seasons: List[int]) -> List[str]:
    """``col: Int64 (2014) vs String (2025)`` for each column whose type changes between seasons."""
    import polars as pl

    first: Dict[str, tuple[Any, int]] = {}
    drift: Dict[str, str] = {}
    for frame, season in zip(frames, seasons):
        for name, dtype in frame.schema.items():
            if dtype == pl.Null:
                continue  # an all-null column in an empty season says nothing about the type
            if name not in first:
                first[name] = (dtype, season)
            elif dtype != first[name][0] and name not in drift:
                drift[name] = f"{name}: {first[name][0]} ({first[name][1]}) vs {dtype} ({season})"
    return list(drift.values())


def _parse_options(options: List[str]) -> Dict[str, Any]:
    parsed: Dict[str, Any] = {}
    for opt in options:
        key, sep, raw = opt.partition("=")
        if not sep or not key.isidentifier():
            raise ValueError(f"--option takes key=value, got {opt!r}")
        try:
            parsed[key] = json.loads(raw)
        except json.JSONDecodeError:
            parsed[key] = raw
    return parsed


@app.command(name="load", group=_RUN)
def load(
    loader: str,
    *,
    seasons: Annotated[Optional[List[int]], Parameter(name=["--seasons", "-s"], consume_multiple=True)] = None,
    format: Annotated[Optional[Format], Parameter(name=["--format", "-f"])] = None,
    output: Annotated[Optional[Path], Parameter(name=["--output", "-o"])] = None,
    option: Annotated[Optional[List[str]], Parameter(name=["--option", "-O"])] = None,
) -> int:
    """Run a release loader (load_*), one season at a time with progress, and write the result.

    Args:
        loader: Loader name, e.g. load_nfl_pbp (see `sdv search --kind dataset`).
        seasons: Seasons to load, e.g. --seasons 2023 2024.
        format: table (a preview), json, ndjson, csv or parquet (needs --output).
        output: File to write; omit for stdout.
        option: Extra loader argument as key=value (repeatable); values parse as JSON when they can.
    """
    if not re.fullmatch(r"load_[a-z0-9_]+", loader):
        raise ValueError(f"{loader!r} is not a loader name (they start with load_)")
    fmt = _output_format(format, output)
    kwargs = _parse_options(option or [])
    if "seasons" in kwargs:
        raise ValueError("pass seasons with --seasons, not --option")
    import sportsdataverse

    fn = getattr(sportsdataverse, loader, None)
    if fn is None:
        from rapidfuzz import process

        names = [n for n in dir(sportsdataverse) if n.startswith("load_")]
        near = [m for m, _s, _i in process.extract(loader, names, limit=3, score_cutoff=60)]
        _err.print(render.miss("loader", loader, near))
        return 1
    seasons = list(dict.fromkeys(seasons or []))  # --seasons 2024 2024 loads 2024 once
    takes_seasons = "seasons" in inspect.signature(fn).parameters
    if seasons and not takes_seasons:
        raise ValueError(f"{loader} takes no seasons")
    if not seasons:
        if takes_seasons and inspect.signature(fn).parameters["seasons"].default is inspect.Parameter.empty:
            raise ValueError(f"{loader} needs --seasons")
        emit(fn(**kwargs), fmt, output, _out)
        return 0

    import polars as pl
    from rich.progress import BarColumn, MofNCompleteColumn, Progress, TextColumn, TimeElapsedColumn

    frames = []
    with Progress(
        TextColumn("{task.description}"), BarColumn(), MofNCompleteColumn(), TimeElapsedColumn(), console=_err
    ) as bar:
        task = bar.add_task(loader, total=len(seasons))
        for season in seasons:
            bar.update(task, description=f"{loader} {season}")
            frame = fn(seasons=[season], **kwargs)
            if not isinstance(frame, pl.DataFrame):
                if type(frame).__name__ != "DataFrame" or type(frame).__module__.split(".")[0] != "pandas":
                    raise ValueError(f"{loader} returned {type(frame).__name__} for {season}, not a table")
                frame = pl.from_pandas(frame)  # a loader that ignores return_as_pandas=False
            frames.append(frame)
            bar.advance(task)
    drift = _dtype_drift(frames, seasons)
    if drift:
        _err.print(
            Text.assemble(
                ("sdv: ", "bold yellow"),
                "column types differ between seasons, so they were widened to one type: ",
                "; ".join(drift),
            )
        )
    emit(pl.concat(frames, how="diagonal_relaxed"), fmt, output, _out)
    return 0


# ---------------------------------------------------------------------------
# doctor, config, completion
# ---------------------------------------------------------------------------


def _dist(name: str) -> str:
    try:
        return version(name)
    except PackageNotFoundError:
        return ""


def _http_ok(url: str) -> tuple[bool, str]:
    import urllib.request

    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "sdv-doctor"})
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:  # noqa: S310 -- fixed https URLs
            return True, f"HTTP {resp.status}"
    except Exception as e:  # noqa: BLE001 -- any failure is the finding
        return False, f"{e.__class__.__name__}: {e}"


@app.command(name="doctor", group=_SETUP)
def doctor(*, network: bool = False) -> int:
    """Check the install: Python, packages, the docs index, the HTTP cache and the config file.

    Exit code 0 when every check passes, 1 when one fails.

    Args:
        network: Also check that GitHub releases and ESPN answer from this machine.
    """
    from sdv_docs.index import cache_dir
    from sdv_docs.schema import ASSET

    checks: List[tuple[str, bool, str]] = []
    py = sys.version_info
    checks.append(("python", py >= (3, 11), f"{py.major}.{py.minor}.{py.micro}"))
    sdv = _dist("sportsdataverse")
    checks.append(("sportsdataverse", bool(sdv), sdv or "not installed"))
    for dist in ("cyclopts", "rich", "polars"):
        v = _dist(dist)
        checks.append((dist, bool(v), v or "missing"))
    extras = ", ".join(f"{d} {_dist(d)}" for d in ("pandas", "pyarrow", "textual") if _dist(d)) or "none"
    checks.append(("optional packages", True, extras))

    try:
        values = load_config()
        config_ok, config_detail = (
            True,
            f"{config_path()} {values}" if config_path().is_file() else f"{config_path()} (none)",
        )
    except ValueError as e:
        values, config_ok, config_detail = {}, False, str(e)
    pinned = os.environ.get("SDV_DOCS_DB") or values.get("docs_db")
    db = Path(pinned or cache_dir() / ASSET).expanduser()
    if pinned and not db.is_file():
        checks.append(("docs index", False, f"{db} is not a file (SDV_DOCS_DB / docs_db)"))
    elif db.is_file():
        try:
            from sdv_docs.index import Index

            with Index(db) as ix:
                meta = ix.meta()
            checks.append(
                (
                    "docs index",
                    True,
                    f"{db} (built {meta.get('built_at')}, sdv-py {meta.get('sdv_py_commit', '')[:10]})",
                )
            )
        except Exception as e:  # noqa: BLE001 -- a corrupt index is the finding
            checks.append(("docs index", False, f"{db}: {e}"))
    else:
        checks.append(("docs index", True, "not downloaded yet; `sdv search` fetches it"))

    from sportsdataverse import cache

    stats = cache.cache_stats()
    checks.append(("http cache", True, ", ".join(f"{k}={v}" for k, v in stats.items())))
    checks.append(("config", config_ok, config_detail))
    env = [n for n in ("SDV_DOCS_DB", "SDV_PY_PROXY", "SDV_CONFIG", "NO_COLOR") if os.environ.get(n)]
    checks.append(("environment", True, ", ".join(env) + " set" if env else "no SDV_* variables set"))
    if network:
        for name, url in (
            ("github releases", "https://github.com/sportsdataverse/sportsdataverse-py/releases"),
            ("espn site api", "https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard"),
        ):
            ok, detail = _http_ok(url)
            checks.append((name, ok, detail))
    if _state["json"]:
        _print_json([{"check": n, "ok": ok, "detail": d} for n, ok, d in checks])
    else:
        _out.print(render.checks_table(checks))
    return 0 if all(ok for _n, ok, _d in checks) else 1


config_app = App(name="config", help="Defaults kept in sdv.toml (`sdv config path` shows where).", group=_SETUP)
app.command(config_app)


@config_app.command(name="show")
def config_show() -> int:
    """Print the saved settings and the keys that can be set."""
    values = load_config()
    if _state["json"]:
        _print_json(values)
        return 0
    for key, help_ in CONFIG_KEYS.items():
        value = Text(values[key]) if key in values else Text("(unset)", style="dim")
        _out.print(Text.assemble((key, "bold"), " = ", value, (f"  # {help_}", "dim")))
    return 0


@config_app.command(name="path")
def config_show_path() -> int:
    """Print the config file's path."""
    print(config_path())
    return 0


@config_app.command(name="set")
def config_set(key: Literal["format", "docs_db"], value: str) -> int:
    """Save a setting.

    Args:
        key: Setting name.
        value: New value.
    """
    if key == "format" and value not in STDOUT_FORMATS:
        raise ValueError(f"format must be one of {', '.join(STDOUT_FORMATS)} (parquet always needs --output)")
    print(f"saved {key} to {_save_config({key: value})}")
    return 0


@config_app.command(name="unset")
def config_unset(key: Literal["format", "docs_db"]) -> int:
    """Remove a setting.

    Args:
        key: Setting name.
    """
    print(f"removed {key} from {_save_config({key: None})}")
    return 0


app.register_install_completion_command(group=_SETUP)
