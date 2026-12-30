"""Generate the ``yahoo_shangrila`` flat-API endpoint YAML + returns-schemas from
the frozen Yahoo Sports OpenAPI specs (``yahoo/``).

Spec-driven, NOT reverse engineering: every wrapper, parameter and returns-column
below is read out of a committed spec. Idempotent -- the same specs yield
byte-identical output. Modeled on :mod:`gen_on3`.

Only ``yahoo-sports-shangrila.openapi.yaml`` is wrapped: 105 persisted GraphQL
queries on ``graphite-secure.sports.yahoo.com/v1/query/shangrila``.

The two other specs are deliberately NOT wrapped:

* ``yahoo-sports-editorial.openapi.yaml`` (scoreboard + boxscore on
  ``api-secure.sports.yahoo.com/v1/editorial/s``). Yahoo retired that feed on
  2026-11-20 (HTTP 404 for every league), so its two ``editorial_*`` wrappers were
  removed. ``scoreboardGame`` and ``playbookBoxscore`` replace them.
* ``yahoo-sports-ncp.openapi.yaml`` (1 path). It is marked ``deprecated: true`` in
  its own spec and resolves only inside an authenticated page context (needs
  consent cookies + a crumb), returning 401/404 to any programmatic request. Its
  one payload -- the league team list -- is reachable through ``leagueTeams``.

Auth: none. ``graphite-secure`` only requires ``Origin``/``Referer`` headers, which
:mod:`sportsdataverse.providers.yahoo.yahoo_shangrila_runtime` supplies -- so the YAML sets
``getter_module`` but NOT ``auth: true``.

The three locale parameters every path declares (``lang``/``region``/``tz``, all
optional with spec defaults) are NOT emitted as wrapper arguments: the runtime
sends the spec defaults and a caller overrides them with ``params={"lang": ...}``.
Emitting them would add three no-op arguments to all 105 wrappers.

Returns-schemas come from the committed real response of each query
(``tests/fixtures/yahoo_shangrila/<short>.json``): the frames, columns and order are what
the parser emits on it. A column that is null throughout the response takes its type from
the spec. The spec alone was not enough: it types nested objects as opaque strings, so its
column names and order drifted from the parser's on 78 of 93 queries (NM-0495).

A query with no committed response falls back to the spec's 200-response component, by
descending through single-key wrapper levels (``data.leagues[].leaders[]`` -> the
``leaders`` item), then flattening nested objects the way :func:`pandas.json_normalize`
does. Endpoints whose ``data`` object carries more than one collection get
``kind: frames`` (one section per collection).

Run: ``python tools/codegen/gen_yahoo.py``
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import polars as pl
import yaml
from gen_soccer_common import refs_root, write_yaml
from openapi_params import _query_params

from sportsdataverse.dl_utils import underscore
from sportsdataverse.providers.yahoo.yahoo_shangrila_parsers import (
    parse_yahoo_league_odds,
    parse_yahoo_shangrila,
    parse_yahoo_shangrila_tables,
)
from sportsdataverse.providers.yahoo.yahoo_tennis_parsers import YAHOO_TENNIS_MATCHES_SCHEMA

ROOT = Path(__file__).resolve().parents[2]
CAPTURES = ROOT / "tests/fixtures/yahoo_shangrila"

HOST = "https://graphite-secure.sports.yahoo.com/v1/query/shangrila"

_SHANGRILA_PREFIX = "/v1/query/shangrila/"

# Locale params carried by every path; handled by the runtime, not the signature.
_LOCALE_PARAMS = {"lang", "region", "tz"}

# JSON-schema type -> R-style returns-schema type (mirrors gen_on3._DTYPE).
_DTYPE = {
    "integer": "integer",
    "number": "numeric",
    "string": "character",
    "boolean": "logical",
    "object": "character",
    "array": "character",
    "unknown": "character",
}
# JSON-schema type -> python arg annotation for query/path params.
_PYTYPE = {"integer": "int", "string": "str", "boolean": "bool", "number": "float"}

# Queries whose columns depend on what was asked for. Each table below was read from one live
# response, so the note says which, and names what Yahoo's responses for other sports carried.
_BY_SPORT = (
    "The columns depend on the sport. The table below is from a baseball response (2026-12-23); "
    "a football one has other columns, among them {football}."
)
_ONLY_TEAMS = "Yahoo's response on 2026-12-23 (NFL) held ``teams`` only, so the dict has no ``leagues`` table."
_NOTES = {
    "game_stats_leaders": _BY_SPORT.format(
        football="``league_football_team_season_stats0`` to ``league_football_team_season_stats11``"
    ),
    "module_game": _BY_SPORT.format(
        football="``field_position``, ``home_timeouts_remaining`` and ``team_possessing_ball``"
    ),
    "playbook_boxscore_poll": _BY_SPORT.format(football="``down``, ``distance`` and ``drives``")
    + " It also has two more tables, ``football_positions`` and ``football_stat_types``.",
    "playbook_game": _BY_SPORT.format(
        football="``field_position``, ``home_timeouts_remaining`` and ``team_possessing_ball``"
    ),
    "playbook_player": _BY_SPORT.format(
        football="``header_stats_passing``, ``season_stats_passing`` and the same pair for rushing, receiving, "
        "defense, kicking and punting"
    ),
    "playbook_team": _ONLY_TEAMS,
    "team_stats_leaders_v2": _ONLY_TEAMS,
    "playbook_boxscore": "The columns and the two lookup tables depend on the sport. The ones below are from a football "
    "response (2026-12-26, ``is_football='true'``); an NBA one (``is_pro_basketball='true'``) had "
    "``pro_basketball_positions`` and ``basketball_stat_types`` instead, and in ``games`` other columns, among them "
    "``home_bonus`` and ``away_bonus``.",
    "scoreboard_game": "The columns depend on the sport. The table below is from an NFL response (2026-12-26); an NBA one "
    "also had ``is_ist``, and no ``week``, ``weather_temperature``, ``rank_polls`` or tie columns.",
    "playbook_league_odds": "The columns depend on the league. The table below is from an NFL response (2026-12-26); an NBA "
    "one had no ``rank_polls`` columns, and a college football one no standings records. College football also sends its "
    "list of conferences, which is not in the table: ``return_parsed=False`` has it.",
    "league_game_ids_by_date": "A call by ``season`` and ``week`` (college football, 2026-12-26) had ``playoff_series`` in "
    "place of ``season_phase``.",
    "season_team_stats_football_punting": "Yahoo names nine statistics here and fills one, games played: on 2026-12-26 "
    "punts, yards per punt and the other six were null for all 136 college teams of 2025. For the NFL it listed no teams "
    "(2025 and 2026 seasons).",
}

#: Queries Yahoo no longer serves (each asked on 2026-12-23 and 2026-12-26).
_DEAD = {
    "common_pills": "Yahoo answers HTTP 404 for ``common/pills`` (2026-12-23 and 2026-12-26).",
    "consensus_rankings_php": "Yahoo answers HTTP 400, ``Unknown Query: consensus-rankings.php`` (2026-12-23 and "
    "2026-12-26).",
}

#: The parser of a query that neither shared parser reads right.
_PARSERS = {"playbook_league_odds": parse_yahoo_league_odds}

#: What one row is, where the key path to the rows does not say it.
_ROW = {
    "league_game_ids_by_date": "one row per game",
    "playbook_league_odds": "one row per game, its bets as JSON",
}

#: What a parameter takes, where its general description is wrong for this query.
_PARAM_DOCS = {("league_game_ids_by_date", "dates"): "Date (YYYY-MM-DD)."}

#: A call that answered on 2026-12-26, for the queries whose committed response is that call's.
_COLLEGE_2025 = {"season": 2025, "league": "ncaaf", "league_structure": "ncaaf.struct.div.1", "count": 25}
_EXAMPLE_ARGS: Dict[str, Dict[str, Any]] = {
    "league_game_ids": {"league": "nfl", "count": "20"},
    "league_game_ids_by_date": {"leagues": "nfl", "dates": "2026-12-24"},
    "league_injuries": {"league_id": "nfl"},
    "playbook_boxscore": {"game_id": "nfl.g.20261224021", "is_football": "true"},
    "playbook_league_odds": {"league": "nfl"},
    "scoreboard_game": {"game_id": "nfl.g.20261224021"},
    "season_stats_football_passing_ncaaf": {**_COLLEGE_2025, "sort_stat_id": "PASSING_YARDS"},
    "season_team_stats_football_punting": {**_COLLEGE_2025, "sort_stat_id": "PUNTS"},
    "team_roster": {"team_id": "nfl.t.21"},
    "team_transactions": {"team_id": "nfl.t.21"},
}


def _load(name: str) -> dict:
    return yaml.safe_load((refs_root() / "yahoo" / name).read_text(encoding="utf-8"))


def _short(tail: str) -> str:
    """snake_case slug from a path tail (``OlyMedalCount`` -> ``oly_medal_count``).

    Non-alphanumerics collapse to ``_`` first so ``common/pills`` and
    ``consensus-rankings.php`` become ``common_pills`` / ``consensus_rankings_php``.
    """
    slug = underscore(re.sub(r"[^A-Za-z0-9]+", "_", tail))
    return re.sub(r"_+", "_", slug).strip("_").lower()


# ---------------------------------------------------------------------------
# response-schema resolution
# ---------------------------------------------------------------------------


def _descend(key: str, node: dict) -> Tuple[str, dict, List[str]]:
    """Walk down single-key wrapper levels to the schema of one output ROW.

    Yahoo wraps its rows in one or more single-key envelopes:
    ``data.leagues[0].leaders[]`` carries a ``leagues`` array whose only property
    is ``leaders``. Descending only through levels that have EXACTLY one property
    (and only into a nested collection/object, never a scalar leaf) lands on the
    row schema without guessing. The parser applies the identical rule to the live
    payload, which is what keeps the ``@return`` table honest.

    Args:
        key: name of the collection ``node`` was reached under.
        node: JSON-schema node for that collection.

    Returns:
        ``(final_key, row_schema, path)`` -- the key the rows sit under, the
        schema of one row, and the descended key path.
    """
    path = [key]
    while isinstance(node, dict):
        if node.get("type") == "array":
            node = node.get("items") or {}
            continue
        props = node.get("properties") or {}
        if len(props) == 1:
            only_key, only_val = next(iter(props.items()))
            if isinstance(only_val, dict) and (only_val.get("type") == "array" or only_val.get("properties")):
                key, node, path = only_key, only_val, [*path, only_key]
                continue
        break
    return key, node if isinstance(node, dict) else {}, path


def _flat_cols(obj: dict, prefix: str = "") -> List[Dict[str, str]]:
    """Flatten a row schema's properties the way ``json_normalize(sep="_")`` does.

    Nested OBJECTS with declared properties are flattened into ``parent_child``
    columns (matching the parser); arrays and untyped nodes stay one stringified
    ``character`` column.
    """
    cols: List[Dict[str, str]] = []
    seen: set = set()
    for name, pv in (obj or {}).get("properties", {}).items():
        pv = pv if isinstance(pv, dict) else {}
        key = f"{prefix}{name}"
        if pv.get("type") == "object" and pv.get("properties"):
            cols.extend(_flat_cols(pv, f"{key}_"))
            continue
        col = underscore(key)
        if col in seen:
            continue
        seen.add(col)
        cols.append({"name": col, "type": _DTYPE.get(pv.get("type") or "unknown", "character"), "description": ""})
    # de-duplicate across recursion levels, first occurrence wins
    out: List[Dict[str, str]] = []
    taken: set = set()
    for c in cols:
        if c["name"] in taken:
            continue
        taken.add(c["name"])
        out.append(c)
    return out


def _data_props(op: dict, spec: dict) -> Optional[Dict[str, Any]]:
    """The ``data`` object's properties for an op's 200 response, or ``None``.

    ``None`` means the spec declares a bare ``{"type": "object"}`` (five queries
    whose body was never captured), so no columns can be resolved.
    """
    schema = op["responses"]["200"]["content"]["application/json"]["schema"]
    ref = schema.get("$ref")
    if not ref:
        return None
    resp = spec["components"]["schemas"][ref.rsplit("/", 1)[-1]]
    data = (resp.get("properties") or {}).get("data") or {}
    return data.get("properties") or None


def _capture(short: str) -> Optional[dict]:
    """The committed real response of a query, ``None`` when there is none."""
    path = CAPTURES / f"{short}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def _is_multi(short: str, props: Optional[Dict[str, Any]]) -> bool:
    """Whether a query's ``data`` holds more than one collection, by the spec or by its response.

    Either is enough: a response can lack a collection another sport's has, and the spec knows
    nothing about the queries whose body was never captured for it.
    """
    return len(props or {}) > 1 or len((_capture(short) or {}).get("data") or {}) > 1


def _observed_cols(df: pl.DataFrame, spec_cols: List[Dict[str, str]]) -> List[Dict[str, str]]:
    """One parsed frame's columns, in order; a column with no value in the response keeps the spec's type."""
    spec_type = {c["name"]: c["type"] for c in spec_cols}
    cols = []
    for name, dtype in df.schema.items():
        known = spec_type.get(name)
        if df[name].null_count() == df.height:
            kind = known or "character"
        elif dtype.is_integer():
            kind = "numeric" if known == "numeric" else "integer"
        elif dtype.is_float():
            kind = "numeric"
        elif dtype == pl.Boolean:
            kind = "logical"
        elif dtype == pl.String:
            kind = "character"
        else:
            raise ValueError(f"no returns-schema type for {name}: {dtype}")
        cols.append({"name": name, "type": kind, "description": ""})
    return cols


def _captured_doc(short: str, props: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The returns-schema of a query as its parser reads the committed response; ``None`` without one."""
    raw = _capture(short)
    if raw is None:
        return None
    spec_cols = {underscore(k): _flat_cols(_descend(k, v)[1]) for k, v in (props or {}).items()}
    if not _is_multi(short, props):
        only = next(iter(spec_cols.values()), [])
        parse = _PARSERS.get(short, parse_yahoo_shangrila)
        return {"schema": short, "kind": "dataframe", "columns": _observed_cols(parse(raw), only)}
    frames = []
    for section, df in parse_yahoo_shangrila_tables(raw).items():
        frames.append({"section": section, "columns": _observed_cols(df, spec_cols.get(section, []))})
    return {"schema": short, "kind": "frames", "frames": frames}


def _schema_doc(short: str, props: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Build the returns-schema document for one shangrila endpoint."""
    captured = _captured_doc(short, props)
    if captured is not None:
        return captured
    if not props:
        return {"schema": short, "kind": "dataframe", "columns": []}
    if len(props) == 1:
        key, node = next(iter(props.items()))
        _, row, _ = _descend(key, node)
        return {"schema": short, "kind": "dataframe", "columns": _flat_cols(row)}
    frames = []
    for key, node in props.items():
        _, row, _ = _descend(key, node)
        frames.append({"section": underscore(key), "columns": _flat_cols(row)})
    return {"schema": short, "kind": "frames", "frames": frames}


# ---------------------------------------------------------------------------
# tennis
# ---------------------------------------------------------------------------

_TENNIS_SEASON = "Season year (e.g. ``2026``)."
_TENNIS_ID = "Yahoo tournament id (e.g. ``65`` for Wimbledon), the ``tournament_id`` column of the match rows."

#: What the spec cannot say about the five tennis queries: the parser that reaches the matches, a call that answers,
#: and what each argument does. Every statement was checked on live calls, 2026-12-23.
_TENNIS: Dict[str, Dict[str, Any]] = {
    "tennis_tournament": {
        "summary": "One tennis tournament's draws, men's, women's and mixed -> one row per match",
        "parser": "parse_yahoo_tennis_matches",
        "example_args": {"tournament_id": "65", "season": "2026"},
        "params": {
            "tournament_id": _TENNIS_ID,
            "season": "Season year (e.g. ``2026``). Pass it: without one Yahoo picks an edition itself, not always the "
            "latest. Full Wimbledon draws were there from 2021, none for 2020 or before.",
        },
    },
    "tennis_matches_by_date": {
        "summary": "One tennis tournament's matches on one day -> one row per match",
        "parser": "parse_yahoo_tennis_matches",
        "example_args": {"tournament_id": "65", "season": "2026", "date": "2026-07-01"},
        "params": {
            "tournament_id": _TENNIS_ID + " Without it there are no matches.",
            "season": _TENNIS_SEASON,
            "date": "Day to read (``YYYY-MM-DD``). Without it there are no matches.",
        },
    },
    "tennis_tournaments_by_date": {
        "summary": "Every tennis match Yahoo lists on one day, all tournaments -> one row per match",
        "parser": "parse_yahoo_tennis_matches",
        "example_args": {"date": "2026-07-01"},
        "params": {
            "season": _TENNIS_SEASON + " Optional; one that is not the date's own year answers nothing.",
            "date": "Day to read (``YYYY-MM-DD``). Without it there are no matches.",
        },
    },
    "tennis_tournaments": {
        "summary": "The season's tennis tournaments -> one row per event (a tournament's singles and doubles are two)",
        "example_args": {"league_id": "atp", "season": "2026"},
        "params": {
            "league_id": "``atp`` (men's and mixed) or ``wta``, in lower case (``ATP`` answers no rows). Pass one: the "
            "list without a league leaves out events that the two leagues' own lists hold.",
            "match_type": "``SINGLES`` or ``DOUBLES``; both by default.",
            "season": _TENNIS_SEASON + " The lists start after 2016.",
        },
    },
    "playbook_tennis_match": {
        "summary": "One tennis match: players, seeds, set scores, round, venue and surface -> one row. Yahoo sends no "
        "point-by-point and no match statistics",
        "example_args": {"game_id": "ten.g.15753055"},
        "params": {"game_id": "Yahoo match id (e.g. ``ten.g.15753055``), the ``match_id`` column of the match rows."},
    },
}

#: The one returns-schema the three match-row queries share.
_TENNIS_MATCHES = "tennis_matches"


def _is_match_rows(short: str) -> bool:
    return _TENNIS.get(short, {}).get("parser") == "parse_yahoo_tennis_matches"


def _tennis_matches_doc() -> Dict[str, Any]:
    """The match rows' returns-schema, read off the parser's own so the two cannot differ."""
    types = {pl.String: "character", pl.Int64: "integer"}
    columns = [{"name": n, "type": types[t], "description": ""} for n, t in YAHOO_TENNIS_MATCHES_SCHEMA.items()]
    return {"schema": _TENNIS_MATCHES, "kind": "dataframe", "columns": columns}


def _apply_tennis(entry: Dict[str, Any]) -> None:
    """Write :data:`_TENNIS` over a generated endpoint entry; an argument it does not describe is an error."""
    extra = _TENNIS.get(entry["short"])
    if extra is None:
        return
    entry["summary"] = extra["summary"]
    entry["example_args"] = extra["example_args"]
    if _is_match_rows(entry["short"]):
        entry["parser"] = extra["parser"]
        entry["returns_schema"] = f"native/yahoo_shangrila/{_TENNIS_MATCHES}"
    params = entry.get("extra_params") or []
    if {p["name"] for p in params} != set(extra["params"]):
        raise ValueError(f"{entry['short']}: _TENNIS describes {sorted(extra['params'])}, the spec has {params}")
    for param in params:
        param["description"] = extra["params"][param["name"]]


# ---------------------------------------------------------------------------
# endpoint entries
# ---------------------------------------------------------------------------


def _tables(short: str, props: Optional[Dict[str, Any]]) -> List[str]:
    """The tables a multi-collection query can return: its response's, then those only the spec has."""
    return list(dict.fromkeys(underscore(k) for k in [*((_capture(short) or {}).get("data") or {}), *(props or {})]))


def _row_path(data: Dict[str, Any]) -> str:
    """The dotted key path to the rows of a single-collection response (the parser's descent, naming the keys)."""
    path: list[str] = []
    node: object = data
    while True:
        node = node[0] if isinstance(node, list) and node else node
        if not isinstance(node, dict) or len(node) != 1:
            return ".".join(path)
        key, inner = next(iter(node.items()))
        if not isinstance(inner, (list, dict)):
            return ".".join(path)
        path.append(key)
        node = inner


def _summary(op: dict, qname: str, props: Optional[Dict[str, Any]]) -> str:
    """Prefer the spec summary; replace the bare ``shangrila: X`` stub with the
    query name plus the collection(s) the parser will surface."""
    short = _short(qname)
    spec_summary = op.get("summary") or ""
    if not spec_summary.startswith("shangrila: "):
        return spec_summary
    if _is_multi(short, props):
        return f"Yahoo shangrila persisted query `{qname}` -> tables: {', '.join(_tables(short, props))}"
    if short in _ROW:
        return f"Yahoo shangrila persisted query `{qname}` -> {_ROW[short]}"
    raw = _capture(short)
    if props is None and raw is not None:
        return f"Yahoo shangrila persisted query `{qname}` -> one row per `{_row_path(raw['data'])}` entry"
    if props is None:
        return f"Yahoo shangrila persisted query `{qname}` (response body not captured; shape unknown)"
    key, node = next(iter(props.items()))
    _, _, path = _descend(key, node)
    return f"Yahoo shangrila persisted query `{qname}` -> one row per `{'.'.join(path)}` entry"


def _shangrila_entries(spec: dict) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    for path in sorted(spec["paths"]):
        op = spec["paths"][path]["get"]
        qname = path[len(_SHANGRILA_PREFIX) :]
        short = _short(qname)
        props = _data_props(op, spec)
        multi = _is_multi(short, props)
        entry: Dict[str, Any] = {
            "short": short,
            "summary": _summary(op, qname, props),
            "path": f"/{qname}",
            "parser": _PARSERS[short].__name__
            if short in _PARSERS
            else ("parse_yahoo_shangrila_tables" if multi else "parse_yahoo_shangrila"),
            "returns_schema": f"native/yahoo_shangrila/{short}",
        }
        if multi:
            entry["docstring"] = {
                "parsed_doc": "A dict of polars/pandas DataFrames keyed by the payload's ``data`` collections",
            }
        if short in _NOTES:
            entry.setdefault("docstring", {})["notes"] = [_NOTES[short]]
        # required="ignore" until the owner rules on A-M23 (57 spec-required params on 19 routes)
        qps = _query_params(op, pytypes=_PYTYPE, skip=_LOCALE_PARAMS, description=None)
        for param in qps or []:
            if (short, param["name"]) in _PARAM_DOCS:
                param["description"] = _PARAM_DOCS[short, param["name"]]
        if qps:
            entry["extra_params"] = qps
        if short in _EXAMPLE_ARGS:
            entry["example_args"] = dict(_EXAMPLE_ARGS[short])
        if short in _DEAD:
            entry["deprecated"] = {"note": _DEAD[short]}
        _apply_tennis(entry)
        entries.append(entry)
    return entries


# ---------------------------------------------------------------------------


def main() -> None:
    shangrila = _load("yahoo-sports-shangrila.openapi.yaml")

    entries = _shangrila_entries(shangrila)
    shorts = [e["short"] for e in entries]
    dupes = sorted({s for s in shorts if shorts.count(s) > 1})
    if dupes:
        raise ValueError(f"duplicate yahoo shorts: {dupes}")

    doc = {
        "api": "yahoo_shangrila",
        "host": HOST,
        "name_pattern": "yahoo_{short}",
        "module": "yahoo_shangrila",
        "parser_module": "providers.yahoo.yahoo_shangrila_parsers",
        "getter_module": "sportsdataverse.providers.yahoo.yahoo_shangrila_runtime",
        "qualifier": "",
        "passthrough_query": False,
        "runtime_imports": ["_get"],
        "docstring": {
            "example_import": True,
            "example_import_from": "sportsdataverse.providers.yahoo.yahoo_shangrila",
            "see_also": [
                {
                    "name": "cfbfastR",
                    "url": "https://cfbfastR.sportsdataverse.org",
                    "note": "R sister package for college football",
                },
                {
                    "name": "Yahoo Sports",
                    "url": "https://sports.yahoo.com",
                    "note": "data origin (unofficial, undocumented endpoints)",
                },
            ],
        },
        "endpoints": entries,
    }
    write_yaml(ROOT / "tools/codegen/endpoints/yahoo_shangrila.yaml", doc)

    schema_dir = ROOT / "tools/codegen/schemas/native/yahoo_shangrila"
    schema_dir.mkdir(parents=True, exist_ok=True)
    for stale in schema_dir.glob("*.yaml"):
        stale.unlink()
    for path in sorted(shangrila["paths"]):
        short = _short(path[len(_SHANGRILA_PREFIX) :])
        props = _data_props(shangrila["paths"][path]["get"], shangrila)
        if not _is_match_rows(short):
            write_yaml(schema_dir / f"{short}.yaml", _schema_doc(short, props))
    write_yaml(schema_dir / f"{_TENNIS_MATCHES}.yaml", _tennis_matches_doc())

    print(f"yahoo_shangrila: {len(entries)} endpoints")


if __name__ == "__main__":
    main()
