"""Generate the ``on3`` flat-API endpoint YAML + returns-schemas from the On3
Recruit Database OpenAPI spec (``api.on3.com/public/rdb``, auth-free).

Idempotent: same spec -> byte-identical output. Modeled on ``gen_nba_stats.py``.

The generator reads the frozen OpenAPI spec (from the maintainers' private reference
checkout, ``$SDV_REFS_REPO``) and emits:

* ``tools/codegen/endpoints/on3.yaml`` -- one endpoint per usable GET op, host
  ``https://api.on3.com/public/rdb/v1`` (the single ``/rdb/v2`` op carries an
  endpoint-level ``host`` override so ``host + path`` == the real URL for both).
* ``tools/codegen/schemas/native/on3/<short>.yaml`` -- returns-schema per endpoint
  (see ``_schema``): the columns ``parse_on3_rdb`` emits on the committed capture
  ``tests/fixtures/on3/<short>.json``; without one (or with zero rows), no columns
  and an ``unverified`` reason. The two legacy scrape schemas
  (``on3_player_rankings`` / ``on3_team_rankings``) that back the demoted
  ``_next/data`` rankings shim are PRESERVED, never clobbered.

Run: ``python tools/codegen/gen_on3.py``
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from collections.abc import Mapping
from typing import Any, Dict, List, Tuple

import yaml
from gen_soccer_common import refs_root, write_yaml
from openapi_params import _query_params

from sportsdataverse.cfb.on3_parsers import parse_on3_rdb
from sportsdataverse.dl_utils import underscore

ROOT = Path(__file__).resolve().parents[2]
FIXTURE_DIR = ROOT / "tests/fixtures/on3"
_POLARS_TO_R = {"Int64": "integer", "Float64": "numeric", "Boolean": "logical"}

HOST = "https://api.on3.com/public/rdb/v1"
HOST_V2 = "https://api.on3.com/public/rdb/v2"

# Legacy scrape schemas backing the demoted rankings shim -- never deleted/regenerated.
_PRESERVE = {"on3_player_rankings", "on3_team_rankings"}

# RDB shorts that would collide with a *deprecated* ``on3_rankings`` shim public
# name -- renamed so the shim keeps the exact legacy name (continuity) and the RDB
# native (``/player/{personKey}/rankings``, a player's current ranking) stays
# reachable under a distinct, stable name.
_SHORT_OVERRIDES = {"player_rankings": "player_person_rankings"}

# JSON-schema type -> R-style returns-schema type (mirrors gen_nba_stats._DTYPE).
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
_PYTYPE = {"integer": "int", "string": "str", "boolean": "bool"}

# Representative example values (docs only), keyed by snake-cased path-param name.
# Sourced from the committed capture manifest (person 89617, org 1867, recruitment
# 270036, football-2025).
_EXAMPLE: Dict[str, Any] = {
    "person_key": 89617,
    "player_key": 89617,
    "ps_key": 89617,
    "connection_key": 89617,
    "user_key": 89617,
    "org_key": 1867,
    "organization_key": 1867,
    "recruitment_key": 270036,
    "rec_key": 270036,
    "video_key": 1,
    "key": 1,
    "sport_slug": "football",
    "year": 2025,
}

_TOKEN = re.compile(r"\{([^}]+)\}")


def _spec_path() -> Path:
    return refs_root() / "on3" / "on3-recruit-database.openapi.yaml"


def _load_spec() -> dict:
    return yaml.safe_load(_spec_path().read_text(encoding="utf-8"))


def _short_from_path(path: str) -> str:
    """snake_case slug from an RDB path (version prefix + ``{...}`` params stripped).

    ``/rdb/v1/team-ranking/{sport}-{year}/team-rankings`` -> ``team_ranking_team_rankings``;
    ``/rdb/v2/nil-100`` -> ``nil_100_v2`` (the ``_v2`` suffix disambiguates the
    ``/rdb/v1/nil-100`` sibling). A "by-id" detail route ending in ``/{param}``
    appends the param name so it does not collapse onto its list sibling
    (``/collective-groups/{key}`` -> ``collective_groups_key`` vs
    ``/collective-groups`` -> ``collective_groups``).
    """
    is_v2 = path.startswith("/rdb/v2")
    rest = path[len("/rdb/v2") :] if is_v2 else path[len("/rdb/v1") :]
    tokens = [t for t in re.split(r"[^A-Za-z0-9]+", _TOKEN.sub("", rest)) if t]
    short = "_".join(t.lower() for t in tokens)
    stripped = rest.rstrip("/")
    if stripped.endswith("}"):  # trailing /{param} detail route -> keep the id in the slug
        suffix = _snake_token(_TOKEN.findall(stripped)[-1])
        short = f"{short}_{suffix}" if short else suffix
    if is_v2:
        short += "_v2"
    return _SHORT_OVERRIDES.get(short, short)


def _usable(op: dict) -> bool:
    """Keep an op unless the live probe flagged it 400/404 (dead route).

    204 (empty body -> tolerable zero-row frame) and unflagged/validated ops are
    kept. Handles both the dict form (``{"status": 404}``) and the bare-int form
    (``404``) the spec actually uses.
    """
    xls = op.get("x-live-status")
    status = xls.get("status") if isinstance(xls, dict) else xls
    return status not in (400, 404)


def _snake_token(tok: str) -> str:
    """snake_case a path-param token. ``sport`` -> ``sport_slug`` so it is NOT
    caught by the renderer's ESPN ``{sport}``/``{league}`` slug substitution
    (which would blank it for a flat, league-less API)."""
    if tok == "sport":
        return "sport_slug"
    return underscore(tok)


def _resolve_ref(spec: dict, schema: Any) -> dict:
    seen: set = set()
    while isinstance(schema, dict) and "$ref" in schema:
        name = schema["$ref"].split("/")[-1]
        if name in seen:
            return {}
        seen.add(name)
        schema = spec["components"]["schemas"].get(name, {})
    return schema if isinstance(schema, dict) else {}


def _row_schema(op: dict, spec: dict) -> dict:
    """Resolve the 200-response schema to the schema of ONE parsed row.

    Handles the three RDB shapes: a top-level array (unwrap ``items``), a
    ``*PagedData`` object (unwrap the ``list`` array's ``items``), or a plain
    object / ``On3*Live`` component (the object itself is the row).
    """
    resp = op.get("responses", {}).get("200") or op.get("responses", {}).get(200) or {}
    schema = _resolve_ref(spec, resp.get("content", {}).get("application/json", {}).get("schema") or {})
    if schema.get("type") == "array":
        return _resolve_ref(spec, schema.get("items", {}))
    lst = schema.get("properties", {}).get("list")
    if isinstance(lst, dict) and lst.get("type") == "array":
        return _resolve_ref(spec, lst.get("items", {}))
    return schema


def _spec_types(spec: dict, schema: dict, prefix: str = "", seen: frozenset = frozenset()) -> Dict[str, str]:
    """``{column: json type}`` for a row schema's leaves, named the way ``parse_on3_rdb``
    flattens them (``json_normalize(sep="_")`` then ``underscore``). Used only to type a
    captured column that is all-null in its capture."""
    out: Dict[str, str] = {}
    for name, pv in schema.get("properties", {}).items():
        pv = pv or {}
        if len(pv.get("allOf") or []) == 1:
            pv = pv["allOf"][0]
        ref = pv.get("$ref", "")
        node = _resolve_ref(spec, pv)
        if node.get("properties") and ref not in seen:
            out.update(_spec_types(spec, node, f"{prefix}{name}_", seen | {ref}))
        else:
            out[underscore(f"{prefix}{name}")] = node.get("type") or "unknown"
    return out


def _captured_columns(short: str, spec_types: Dict[str, str]) -> List[Dict[str, str]]:
    """Columns ``parse_on3_rdb`` emits on the committed capture (``[]`` when there is
    none, or it parses to no columns). An all-null column carries no type signal, so
    it takes the response type's declared type."""
    path = FIXTURE_DIR / f"{short}.json"
    if not path.exists():
        return []
    df = parse_on3_rdb(json.loads(path.read_text(encoding="utf-8")))
    cols = []
    for col, dtype in df.schema.items():
        if df[col].null_count() < df.height:
            rtype = _POLARS_TO_R.get(str(dtype), "character")
        else:
            rtype = _DTYPE.get(spec_types.get(col, "unknown"), "character")
        cols.append({"name": col, "type": rtype, "description": ""})
    return cols


# Why a capture-less endpoint publishes no table. Measured 2026-10-05: of the 9
# endpoints with a capture whose response type is authoritative (on3_ts_api) and flat
# -- the best case -- the spec's field names matched parse_on3_rdb's columns on only 7
# (filters_draft_rounds emits ``round``, not ``value``; people_latest_valuation emits 5
# fields the spec lacks), and nullable integers come back Float64.
_MEASURED = (
    "names derived from the OpenAPI response type matched parse_on3_rdb's output on only "
    "7 of the 9 checkable endpoints, so none are published"
)


def _has_nested(spec: dict, schema: dict) -> bool:
    """True when a row has a nested object or free-form map, whose flattened column names
    depend on which of them are null in the data."""
    for pv in (schema.get("properties") or {}).values():
        pv = pv or {}
        if len(pv.get("allOf") or []) == 1:
            pv = pv["allOf"][0]
        node = _resolve_ref(spec, pv)
        if node.get("properties") or "additionalProperties" in node:
            return True
    return False


def _unverified_reason(short: str, op: dict, spec: dict) -> str:
    """Why this endpoint publishes no table -- the specific cause, then the measurement."""
    if (FIXTURE_DIR / f"{short}.json").exists():
        why = "its committed capture has 0 rows, so the parser emits no columns"
    elif op.get("x-source") != "on3_ts_api":
        why = f"no committed capture with rows, and the response type is only heuristically mapped (x-source: {op.get('x-source')})"
    elif not _row_schema(op, spec).get("properties"):
        why = "no committed capture with rows, and each row is a bare scalar with no named fields"
    elif _has_nested(spec, _row_schema(op, spec)):
        why = "no committed capture with rows, and the row has nested objects whose flattened column names depend on which are null in the data"
    else:
        why = "no committed capture with rows"
    return f"{why}; {_MEASURED}"


def _schema(short: str, op: dict, spec: dict) -> Dict[str, Any]:
    """Returns-schema from the committed capture; else no columns, marked ``unverified``."""
    doc: Dict[str, Any] = {"schema": short, "kind": "dataframe"}
    doc["columns"] = _captured_columns(short, _spec_types(spec, _row_schema(op, spec)))
    if not doc["columns"]:
        doc["unverified"] = _unverified_reason(short, op, spec)
    return doc


def _path_params(path: str) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for tok in _TOKEN.findall(path):
        name = _snake_token(tok)
        out.append({"name": name, "type": "str" if name == "sport_slug" else "int", "required": True})
    return out


def _emit_path(path: str, is_v2: bool) -> str:
    rest = path[len("/rdb/v2") :] if is_v2 else path[len("/rdb/v1") :]
    return _TOKEN.sub(lambda m: "{" + _snake_token(m.group(1)) + "}", rest)


# The public gateway accepts these calls even where the frozen spec lacks
# parameters. See reader_replay/on3_examples.json for the actual requests.
_FOOTBALL_CLASS = {"sport_key": 1, "year": 2025}
_EXAMPLES: dict[str, Mapping[str, str | int]] = {
    "collective_groups_key": {"key": 221},
    "draft_organization_rank": _FOOTBALL_CLASS,
    "draft_pick_organization_rank": _FOOTBALL_CLASS,
    "drafts": {**_FOOTBALL_CLASS, "round": 1},
    "drafts_by_stars": {**_FOOTBALL_CLASS, "year_span": 1},
    "drafts_by_stars_summary": _FOOTBALL_CLASS,
    "drafts_players": _FOOTBALL_CLASS,
    "nil_100": {"year": 2025},
    "nil_compliances_state": {"abr": "AL"},
    "nil_rankings": _FOOTBALL_CLASS,
    "organizations_draft_class_by_state": _FOOTBALL_CLASS,
    "organizations_draft_class_by_year": _FOOTBALL_CLASS,
    "organizations_draft_count_by_stars": _FOOTBALL_CLASS,
    "organizations_draft_count_by_year": _FOOTBALL_CLASS,
    "organizations_draft_ranking_summary": _FOOTBALL_CLASS,
    "organizations_drafted_players": _FOOTBALL_CLASS,
    "organizations_drafts_by_stars_summary": {"year": 2025},
    "organizations_roster": _FOOTBALL_CLASS,
    "person_sport_rankings": _FOOTBALL_CLASS,
    "quotes_key": {"key": 26},
    "team_ranking_bluechips_team_rankings": {"sport_slug": "1"},
    "videos_video_key": {"video_key": 159962},
}


def _extend_query(short: str, qps: list[dict]) -> None:
    """Append missing wire fields without shifting existing positional parameters."""
    overrides = _EXAMPLES.get(short, {})
    for name, wire, kind in (("year", "year", "int"), ("sport_key", "sportKey", "int"), ("abr", "abr", "str")):
        if name in overrides and not any(param["query_key"] == wire for param in qps):
            qps.append({"name": name, "query_key": wire, "type": kind})


def _endpoint_entry(path: str, op: dict, spec: dict) -> Dict[str, Any]:
    is_v2 = path.startswith("/rdb/v2")
    short = _short_from_path(path)
    pps = _path_params(path)
    path_names = {p["name"] for p in pps}
    entry: Dict[str, Any] = {
        "short": short,
        "summary": op.get("summary") or f"GET {path}",
        "path": _emit_path(path, is_v2),
        "parser": "parse_on3_rdb",
        "returns_schema": f"native/on3/{short}",
    }
    if is_v2:
        entry["host"] = HOST_V2
    if pps:
        entry["path_params"] = pps
    qps = _query_params(op, path_names=path_names, pytypes=_PYTYPE, description=None)
    example = {p["name"]: _EXAMPLE[p["name"]] for p in pps if p["name"] in _EXAMPLE}
    _extend_query(short, qps)
    example.update(_EXAMPLES.get(short, {}))
    if qps:
        entry["extra_params"] = qps
    if "/coaches/" in path and "person_key" in example:
        example["person_key"] = 134971  # 89617 is a player (empty coach answers); 134971 is the captured coach
    if example:
        entry["example_args"] = example
    return entry


def _usable_ops(spec: dict) -> List[Tuple[str, dict]]:
    return sorted(
        ((path, ops["get"]) for path, ops in spec["paths"].items() if "get" in ops and _usable(ops["get"])),
        key=lambda pv: _short_from_path(pv[0]),
    )


def _clean_generated_schema_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    for schema_path in path.glob("*.yaml"):
        if schema_path.stem in _PRESERVE:
            continue
        schema_path.unlink()


def main() -> None:
    spec = _load_spec()
    ops = _usable_ops(spec)
    shorts = [_short_from_path(p) for p, _ in ops]
    dupes = sorted({s for s in shorts if shorts.count(s) > 1})
    if dupes:
        raise ValueError(f"duplicate on3 shorts: {dupes}")
    doc = {
        "api": "on3",
        "host": HOST,
        "name_pattern": "on3_{short}",
        "no_r_fallback": True,  # aggregate tables: no R-package column descriptions
        "module": "on3",
        "parser_module": "cfb.on3_parsers",
        "getter_module": "sportsdataverse.cfb.on3_runtime",
        "qualifier": "",
        "passthrough_query": True,
        "runtime_imports": ["_get"],
        "endpoints": [_endpoint_entry(p, op, spec) for p, op in ops],
    }
    write_yaml(ROOT / "tools/codegen/endpoints/on3.yaml", doc)
    schema_dir = ROOT / "tools/codegen/schemas/native/on3"
    _clean_generated_schema_dir(schema_dir)
    for path, op in ops:
        short = _short_from_path(path)
        if short in _PRESERVE:
            continue
        write_yaml(schema_dir / f"{short}.yaml", _schema(short, op, spec))
    print(f"on3: {len(ops)} endpoints")


if __name__ == "__main__":
    main()
