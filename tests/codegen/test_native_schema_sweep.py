"""Every ``schemas/native/<stem>`` returns schema re-derives from its committed capture (A-N14).

``--check`` never re-derives a returns schema, and ``--schemas`` prints a parser crash on its
own capture and moves on, so a stale schema could not fail CI. This sweep runs each
endpoint's parser on every committed capture of it and compares the result with the
committed schema: frame names, column names and order exactly, and the type of every
column that holds a value. A parser crash on a committed capture fails the sweep.

Stems are discovered from ``tools/codegen/schemas/native/``, captures from the conventions
the capture tooling writes (``native_fixture_map.yaml``, ``tests/fixtures/<stem>/<short>.json``,
``.../endpoints/<short>.json`` and the nba_stats overrides), so a new stem or a new capture
is swept without a test edit; a capture under another name is listed in
``native_capture_index.yaml``. The enumeration lives in ``tools/codegen/native_captures.py``,
which the PR data diff (``tools/pr_data_diff.py``) shares. That is more than ``--schemas`` reads (only
``native_fixture_map.yaml``), which is why the sweep finds schemas ``--schemas`` never re-derives.
``_doc_type`` is one more copy of the polars-to-docs type map task 3.9 unifies (A-L44); import that
one when it lands. A stem whose captures live only in the private reference checkout is listed
in ``_NO_COMMITTED_CAPTURE`` and must stay capture-free, or the sweep asks for its removal.
"""

from __future__ import annotations

import importlib
import json
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pytest
import yaml

from tools.codegen import generate, native_captures

NATIVE = native_captures.NATIVE
FIX = native_captures.FIX
_api = native_captures.api


def _cases() -> Tuple[List[Any], Dict[str, int]]:
    cases: List[Any] = []
    per_stem = dict.fromkeys(native_captures.stems(), 0)
    for stem, short, cap in native_captures.cases():  # shared with tools/pr_data_diff.py
        per_stem[stem] += 1
        stale = _STALE.get((stem, short))
        marks = (
            [pytest.mark.xfail(strict=True, raises=AssertionError, reason=f"A-N14: {stale}; {_OWNER}")] if stale else []
        )
        cases.append(pytest.param(stem, short, cap, id=f"{stem}/{short}/{cap.name}", marks=marks))
    return cases, per_stem


_OWNER = "regenerated in task 3.9 (and --schemas fails on a parser crash in task 4.9)"
# Schemas that do not re-derive from the committed capture today (measured 2026-10-11).
_STALE = {
    ("kalshi", "series"): "the schema names product_metadata_scope, which the parser does not emit on the capture",
    (
        "mlb_statcast",
        "gamefeed",
    ): "the schema documents 9 batted-ball columns; the parser emits 39 pitch columns it lacks",
    ("nfl_api", "game_details_by_slug"): "the schema names replays, which the parser does not emit on the capture",
    ("pff_api", "player_offense_pass_blocking"): "20 schema columns are missing from the parse of PFF's spec example",
    ("pff_api", "team_leaders"): "the schema appends war/waa (+ _rank/_rank_of/_percentile) by name (gen_pff_api "
    "_V2_LATE_COLUMNS, #1256); PFF's spec example predates them",
}


_CASES, _PER_STEM = _cases()
# Stems whose schemas were built from the maintainers' private captures; none is committed here.
_NO_COMMITTED_CAPTURE = {"bart_wbb", "sports247", "sports247_site_pages"}

# Families whose captures ARE committed, under tests/fixtures/<stem>/, but whose parsers need request context
# (EX-SYNC-f): tools/pr_data_diff.py runs them with it (all but hunbasket, whose own tests do, and pleague_preciser,
# which nothing runs yet).
# A capture whose parser needs none goes in native_capture_index.yaml.
_UNMAPPED_CAPTURES = {
    "aba", "acb", "cba", "cibacopa", "easl", "fiba_gdap", "hunbasket", "kbl", "kls", "kzs", "laliganacional", "lnp",
    "pleague_preciser", "plk", "proa", "scb", "sportpress", "tbf", "vtb_infobasket", "wjbl",
}  # fmt: skip


def _doc_type(dtype: Any) -> str:
    s = str(dtype)
    if s.startswith(("Int", "UInt")):
        return "integer"
    if s.startswith("Float"):
        return "number"
    if s == "Boolean":
        return "logical"
    if s in ("String", "Utf8", "Categorical", "Null"):
        return "character"
    return ""  # Date, List, Struct, ...: not a primitive; the container check below compares them


_SCHEMA_TYPE = {"double": "number", "numeric": "number"}
_CONTAINERS = {"list", "struct", "datetime", "date"}
_PRIMITIVE = {"integer", "number", "logical", "character"}  # list / Date / Struct: the container check


def _frames(parsed: Any) -> Dict[Any, Any]:
    return parsed if isinstance(parsed, dict) else {None: parsed}


def _want(doc: dict) -> Dict[Any, List[dict]]:
    if doc.get("kind") == "frames":
        return {b["section"]: b["columns"] for b in doc["frames"]}
    return {None: doc["columns"]}


def _load(cap: Path) -> Any:
    text = cap.read_text(encoding="utf-8")
    return json.loads(text) if cap.suffix == ".json" else text


def test_every_native_stem_is_swept_or_has_no_committed_capture():
    stems = {d.name for d in NATIVE.iterdir() if d.is_dir()}
    assert {s for s, n in _PER_STEM.items() if n == 0} == _NO_COMMITTED_CAPTURE | _UNMAPPED_CAPTURES
    assert [s for s in sorted(_UNMAPPED_CAPTURES) if not (FIX / s).is_dir()] == []
    assert stems - _NO_COMMITTED_CAPTURE and len(_CASES) > 500


_SWEPT = set(native_captures.cases())
_INDEXED = [(stem, short, rel) for stem, m in native_captures.CAPTURE_INDEX.items() for short, rel in m.items()]


@pytest.mark.parametrize(("stem", "short", "rel"), _INDEXED, ids=[f"{s}/{n}" for s, n, _ in _INDEXED])
def test_an_indexed_capture_feeds_its_endpoint(stem: str, short: str, rel: str):
    """A renamed file or endpoint fails here instead of dropping out of the sweep, and no entry parses to nothing."""
    assert (FIX / rel).is_file()
    assert native_captures.NativeCase(stem, short, FIX / rel) in _SWEPT
    endpoint = next(e for e in _api(stem).endpoints if e.short == short)
    parser = getattr(importlib.import_module(f"sportsdataverse.{_api(stem).parser_module}"), endpoint.parser)
    assert any(df.height for df in _frames(parser(_load(FIX / rel))).values())


@pytest.mark.parametrize(("stem", "short", "cap"), _CASES)
def test_native_schema_rederives_from_its_capture(stem, short, cap):
    _check_capture_schema(stem, short, cap)


def test_pff_career_pass_blocking_keeps_seasons_separate_from_the_summary():
    """Only the season rows carry grades. The career total has no season or game."""
    from sportsdataverse.nfl.pff_parsers import parse_pff_player_detail

    cap = FIX / "pff_api" / "player_offense_pass_blocking.json"
    response = _load(cap)["pass_blocking"]
    subject = response["subject"]
    assert "season" not in subject
    summary = dict(response["career"], league_id=subject["league_id"], season=None)
    # PFF supplies an array even for these single-team seasons. Tables store arrays as JSON text.
    assert all(row["franchise_id"] == [7] for row in response["seasons"])
    seasons = [
        dict(row, franchise_id="[7]", player_id=subject["player_id"], league_id=subject["league_id"])
        for row in response["seasons"]
    ]
    assert [(row["season"], row["grades_pass_block"]) for row in seasons] == [(2025, 65.4), (2024, 78.4), (2023, 37.3)]
    assert "grades_pass_block" not in summary
    assert all("game_id" not in row for row in [summary, *seasons])
    for career, expected in ((False, [summary]), (True, seasons)):
        polars = parse_pff_player_detail(_load(cap), career=career)
        pandas = parse_pff_player_detail(_load(cap), career=career, return_as_pandas=True)
        assert polars.columns == list(pandas.columns) == list(expected[0])
        assert polars.to_dicts() == pandas.to_dict("records") == expected


def test_pff_weekly_pass_blocking_preserves_all_fields():
    """The published weekly example includes the 20 fields absent from the career example."""
    from sportsdataverse.nfl.pff_parsers import parse_pff_player_detail

    short = "player_offense_pass_blocking"
    cap = FIX / "pff_api" / "weekly" / f"{short}.json"
    _check_capture_schema("pff_api", short, cap)
    response = _load(cap)["pass_blocking"]
    (week,) = response["weeks"]
    assert week["game_id"] == 23108 and week["grades_pass_block"] == 76.5
    expected = {k: v for k, v in week.items() if k != "game"}
    expected.update({f"game_{k}": v for k, v in week["game"].items()})
    expected.update({k: response["subject"][k] for k in ("league_id", "season")})
    polars = parse_pff_player_detail(_load(cap))
    pandas = parse_pff_player_detail(_load(cap), return_as_pandas=True)
    assert polars.columns == list(pandas.columns) == list(expected)
    assert polars.to_dicts() == pandas.to_dict("records") == [expected]


def _check_capture_schema(stem, short, cap):
    api = _api(stem)
    ep = next(e for e in api.endpoints if e.short == short)
    parser = getattr(importlib.import_module(f"sportsdataverse.{api.parser_module}"), ep.parser)
    doc = yaml.safe_load((NATIVE / stem / f"{short}.yaml").read_text(encoding="utf-8"))
    got = _frames(parser(_load(cap)))  # a crash on a committed capture fails here
    if doc.get("unverified"):  # nothing published: the parser must still emit nothing
        assert not any(df.width for df in got.values()), f"{short}: unverified, but the parser emits columns"
        return
    want = _want(doc)
    if doc.get("frames_by"):  # one frame per value of an argument: the capture is one of them
        (df,) = got.values()
        sec = next((s for s, cols in want.items() if [c["name"] for c in cols] == df.columns), None)
        assert sec is not None, f"columns match no {doc['frames_by']} frame of the schema"
        got = {sec: df}
    assert list(got) == list(want) or doc.get("frames_by"), f"frames {list(got)} != schema {list(want)}"
    for sec, df in got.items():
        cols = {c["name"]: _SCHEMA_TYPE.get(c["type"].lower(), c["type"].lower()) for c in want[sec]}
        assert list(df.columns) == list(cols), f"{sec}: columns differ from the schema"
        bad = {
            col: (cols[col], _doc_type(dt))
            for col, dt in df.schema.items()
            if _doc_type(dt)
            and cols[col] in _PRIMITIVE
            and df[col].null_count() < df.height
            and (cols[col], _doc_type(dt)) != ("number", "integer")  # integral values of a numeric column
            and cols[col] != _doc_type(dt)
        }
        assert not bad, f"{sec}: (schema, parser) {bad}"
        # containers and temporals by the writer's own map (``_doc_type`` above returns "" for them)
        wrong = {
            col: (cols[col], kind)
            for col, dt in df.schema.items()
            if df[col].null_count() < df.height
            and ((kind := generate._pl_to_doc_type(str(dt))) in _CONTAINERS or cols[col] in _CONTAINERS)
            and cols[col] != kind
        }
        assert not wrong, f"{sec}: (schema, parser) {wrong}"


@pytest.mark.parametrize("short", ["player_passing_summary", "player_position_pivot", "player_seasons"])
def test_legacy_player_reports_derive_their_documented_columns_from_their_own_capture(short):
    from tools.codegen.gen_pff import captured_player_schema

    schema = captured_player_schema(short)
    assert schema["schema"] == f"pff_legacy_{short}"
    assert schema == yaml.safe_load((NATIVE / "pff" / f"{short}.yaml").read_text(encoding="utf-8"))
    assert schema["columns"]
    for col in schema["columns"]:
        assert generate.column_description(col, "nfl", "", schema["schema"]), col["name"]


# Keep the broader schema comparisons strict xfails until representative captures
# support every column. Independently fail on any new difference in these payloads.
_GAPS = json.loads(Path(__file__).with_name("native_gaps.json").read_bytes())


def test_all_known_gaps_have_an_independent_replay():
    assert {tuple(key.split("/")[:2]) for key in _GAPS} == set(_STALE)


@pytest.mark.parametrize("projection", sorted(_GAPS))
def test_known_gap_has_exact_captured_shape(projection):
    stem, short, view = projection.split("/")
    record = _GAPS[projection]
    api = _api(stem)
    ep = next(e for e in api.endpoints if e.short == short)
    parse = getattr(importlib.import_module(f"sportsdataverse.{api.parser_module}"), ep.parser)
    payload = _load(FIX / stem / f"{short}.json")
    if view == "exit_velocity":
        # The two batted-ball records in the same real response are the fallback
        # when pitch arrays are absent. Never mix these into the four pitch rows.
        payload = {view: payload[view]}
    frame = parse(payload)
    assert frame.height == record["rows"]
    assert frame.columns == list(record["columns"])
    assert {key: str(dtype) for key, dtype in frame.schema.items()} == record["columns"]
    doc = yaml.safe_load((NATIVE / stem / f"{short}.yaml").read_text(encoding="utf-8"))
    if doc.get("frames_by"):
        assert payload[doc["frames_by"]] == record["section"]
    documented = [c["name"] for c in _want(doc)[record["section"]]]
    assert [c for c in documented if c not in frame.columns] == record["missing"]
    assert [c for c in frame.columns if c not in documented] == record["extra"]
    pandas_frame = parse(payload, return_as_pandas=True)
    # Preserve nullable integers in the pandas API. The default Polars conversion
    # represents integer nulls as float NaNs, so compare via the typed Arrow frame.
    import polars as pl

    # Pandas cannot represent a Polars Null dtype. The captured PFF season
    # column must still be entirely missing on both paths.
    nulls = {key: pl.Null for key, dtype in frame.schema.items() if dtype == pl.Null}
    for key in nulls:
        assert pandas_frame[key].isna().all()
    converted = pl.from_pandas(pandas_frame, schema_overrides=nulls)
    assert converted.schema == frame.schema
    assert converted.equals(frame)
