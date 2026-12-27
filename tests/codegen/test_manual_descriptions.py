import json
import re
import sys

import pytest
import yaml

from tools.codegen import extract_residual_columns as extract
from tools.codegen import generate as gen
from tools.codegen import spec


# Keep this read-only inventory on one worker when running with --dist loadgroup.
pytestmark = pytest.mark.xdist_group("manual_descriptions")


def test_manual_col_desc_schema_then_global_then_empty(monkeypatch):
    fake = {"nfl_load_pbp": {"air_yards": "AY desc"}, "_global": {"season": "SE desc"}}
    monkeypatch.setattr(gen, "_manual_col_descs", lambda: fake)
    assert gen._manual_col_desc("nfl_load_pbp", "air_yards") == "AY desc"
    assert gen._manual_col_desc("other_schema", "season") == "SE desc"  # _global fallback
    assert gen._manual_col_desc("nfl_load_pbp", "season") == "SE desc"  # schema miss -> _global
    assert gen._manual_col_desc("nfl_load_pbp", "unknown") == ""
    assert gen._manual_col_desc(None, "season") == "SE desc"


def test_manual_col_desc_prefers_the_leagues_own_wording(monkeypatch):
    fake = {"standings/pwhl": {"wins": "regulation"}, "standings": {"wins": "all", "rank": "shared"}, "_global": {}}
    monkeypatch.setattr(gen, "_manual_col_descs", lambda: fake)
    assert gen._manual_col_desc("standings", "wins", "pwhl") == "regulation"
    assert gen._manual_col_desc("standings", "rank", "pwhl") == "shared"
    assert gen._manual_col_desc("standings", "wins", "nhl") == "all"


def test_manual_col_desc_reads_the_league_wide_block_before_global(monkeypatch):
    fake = {
        "*/yahoo": {"name": "Yahoo's league name", "week": "Yahoo's week"},
        "events": {"name": "event name"},
        "_global": {"name": "shared name", "week": "shared week"},
    }
    monkeypatch.setattr(gen, "_manual_col_descs", lambda: fake)
    assert gen._manual_col_desc("league_info", "name", "yahoo") == "Yahoo's league name"
    assert gen._manual_col_desc("events", "name", "yahoo") == "event name"  # the table's own text wins
    assert gen._manual_col_desc("league_info", "name", "nfl") == "shared name"  # another league never reads it
    assert gen._manual_col_desc("league_info", "week") == "shared week"


def test_table_cell_desc_priority(monkeypatch):
    fake = {"nfl_load_pbp": {"cpoe": "manual cpoe"}, "_global": {}}
    monkeypatch.setattr(gen, "_manual_col_descs", lambda: fake)
    monkeypatch.setattr(gen, "_r_col_desc", lambda league, col, schema=None: "rdict desc")
    # stored wins over everything
    assert gen.table_cell_description("kept", "nfl", "cpoe", "nfl_load_pbp") == "kept"
    # manual[schema] wins over r-dict
    assert gen.table_cell_description("", "nfl", "cpoe", "nfl_load_pbp") == "manual cpoe"
    # no manual entry -> r-dict
    assert gen.table_cell_description("", "nfl", "other", "nfl_load_pbp") == "rdict desc"
    # schema=None still resolves r-dict (back-compat path)
    assert gen.table_cell_description("", "nfl", "other") == "rdict desc"


def test_return_table_frames_read_section_key_first(monkeypatch):
    # The coverage check (_uncovered) counts a ``<section>.<col>`` manual key as covered, so the
    # reference-page renderer must read it too, or the page stays blank while coverage says done.
    doc = {
        "schema": "fake_frames",
        "kind": "frames",
        "frames": [
            {"section": "drives", "columns": [{"name": "plays", "type": "character", "description": ""}]},
            {"section": "header", "columns": [{"name": "plays", "type": "character", "description": ""}]},
        ],
    }
    fake = {"fake_frames": {"drives.plays": "drive-level plays desc", "plays": "bare plays desc"}, "_global": {}}
    monkeypatch.setattr(gen, "reference_schema", lambda name, league=None: doc)
    monkeypatch.setattr(gen, "_manual_col_descs", lambda: fake)
    monkeypatch.setattr(gen, "_r_col_desc", lambda league, col, schema=None: "")
    out = gen._return_table("fake_frames", "cfb")
    drives, header = out.split("**header**")
    assert "drive-level plays desc" in drives and "bare plays desc" not in drives
    assert "bare plays desc" in header


@pytest.fixture(scope="module")
def schema_rows():
    return extract.iter_schema_columns()


@pytest.mark.parametrize("args", [[], ["--report"]])
def test_description_report_walks_the_inventory_once(args, schema_rows, monkeypatch, capsys):
    calls = 0

    def read_rows():
        nonlocal calls
        calls += 1
        return schema_rows

    monkeypatch.setattr(extract, "iter_schema_columns", read_rows)
    monkeypatch.setattr(sys, "argv", ["extract_residual_columns.py", *args])
    extract.main()
    assert calls == 1
    output = capsys.readouterr().out
    deferred = len(extract.deferred_columns(schema_rows))
    residual = extract.residual_columns(schema_rows)
    if args:
        assert f"deferred cells: {deferred};" in output
        assert f"residual (outside the deferred buckets): {len(residual)}\n" in output
    else:
        result = json.loads(output)
        assert result["columns"] == residual
        assert result["deferred"] == deferred
        assert result["residual"] == sum(result["by_bucket"].values()) == len(residual)


def test_residual_columns_have_required_fields(schema_rows):
    # residual_columns() is empty at full coverage (the goal), so assert the row
    # SHAPE against iter_schema_columns() — the full column walk is always non-empty
    # and shares the residual row shape (residual_columns is a filter of it).
    assert isinstance(extract.residual_columns(schema_rows), list)
    rows = schema_rows
    assert rows, "expected a non-empty schema-column walk"
    sample = rows[0]
    for k in ("schema", "col", "type", "league", "siblings"):
        assert k in sample, f"missing {k} in schema-column row"


def test_residual_total_matches_known_baseline(schema_rows):
    # Baseline ratchets DOWN as buckets are filled (only ever lowered, never raised).
    # 3061 → NFL 1903 → MLB 1304 → NHL 716 → CFB 539 → remaining (Task 7): 0.
    # Terminal: every return-table column now renders a description. A NEW blank
    # column (e.g. a newly-captured endpoint) fails this test until it is authored
    # in tools/codegen/manual_column_descriptions.yaml.
    total = len(extract.residual_columns(schema_rows))
    assert total <= 0, f"residual grew to {total} (>0) — new blank columns need descriptions"


def test_deferred_buckets_do_not_grow(schema_rows):
    # A deferred bucket is capped at its measured backlog, so a NEW blank column in it
    # still fails; lower the cap (never raise it) as columns are authored.
    counts: dict = {}
    for r in extract.deferred_columns(schema_rows):
        counts[r["bucket"]] = counts.get(r["bucket"], 0) + 1
    grown = {
        b: (counts.get(b, 0), cap)
        for b, cap in extract._DEFERRED_BUCKETS.items()
        if cap is not None and counts.get(b, 0) > cap
    }
    assert not grown, f"deferred buckets grew past their cap (count, cap): {grown}"


def test_native_schemas_resolve_fallback_with_their_page_league():
    # A native schema's path names an API family, not a league, but its reference page renders
    # R-dict fallback text with the FLAT_APIS league (``_return_table(rs, prefix)``). The check
    # must resolve with the same league, or it reads text the page never shows.
    import os

    import yaml

    checked = 0
    for stem, prefix in gen.FLAT_APIS:
        y = gen.ENDPOINTS / f"{stem}.yaml"
        if not y.exists():
            continue
        for ep in yaml.load(y.read_text(encoding="utf-8"), Loader=spec.YAML_LOADER)["endpoints"]:
            rs = ep.get("returns_schema")
            path = os.path.join(extract.SCHEMA_DIR, f"{rs}.yaml") if rs else ""
            if path and os.path.exists(path):
                assert extract._league_of(path) == prefix, rs
                checked += 1
    assert checked > 500


_BANNED = re.compile(r"^(the\s+)?\w+(\s+\w+)?\s+(column|field|value|id|name)\.?$", re.I)


def _all_manual_entries():
    d = gen._manual_col_descs()
    for schema, cols in d.items():
        if not isinstance(cols, dict):
            continue
        for col, desc in cols.items():
            yield schema, col, desc


def test_no_orphan_manual_entries(schema_rows):
    rows = schema_rows
    valid = {(r["schema"], r["col"]) for r in rows} | {
        (r["schema"], f"{r['section']}.{r['col']}") for r in rows if r.get("section")
    }
    valid_cols = {r["col"] for r in rows}
    by_league = {(r["league"], c) for r in rows for c in (r["col"], f"{r.get('section')}.{r['col']}")}
    leagues = {lg.prefix for lg in spec.load_leagues(gen.ENDPOINTS / "leagues.yaml").leagues}
    leagues |= {prefix for _, prefix in gen.FLAT_APIS}
    orphans = []
    for schema, col, _ in _all_manual_entries():
        if schema.startswith("fox_api_"):
            # sdv-js public names (``fox_api_<short>``): sdv-py has no Fox Bifrost schema
            # (``schema_compatible: false``), but sdv-js vendors this file and resolves a
            # table's blanks by its public name, so the block is read there, not here.
            continue
        if schema == "_global":
            if col not in valid_cols:
                orphans.append(f"_global.{col}")
        elif (schema, col) not in valid:
            # ``standings/pwhl``: one league's wording for a column of the shared ``standings`` table.
            base, _, league = schema.rpartition("/")
            # ``*/yahoo``: one league's wording for that column in any of its tables.
            known = (league, col) in by_league if base == "*" else (base, col) in valid
            if league not in leagues or not known:
                orphans.append(f"{schema}.{col}")
    assert not orphans, f"manual dict has stale keys (no matching column): {orphans[:10]}"


def test_no_filler_descriptions():
    bad = []
    for schema, col, desc in _all_manual_entries():
        d = (desc or "").strip()
        if len(d) < 15 or d.lower() == col.lower() or _BANNED.match(d):
            bad.append(f"{schema}.{col}: {desc!r}")
    assert not bad, f"filler/low-quality descriptions: {bad[:10]}"


def test_a_season_dict_reads_each_tables_own_descriptions(monkeypatch):
    fake = {
        "load_mlb_retrosheet_plays": {"gid": "the play's game"},
        "load_mlb_retrosheet_schedules": {"date": "the scheduled day"},
        "load_mlb_retrosheet_subset": {"plays.runs": "its own wording"},
        "_global": {"gid": "shared"},
    }
    monkeypatch.setattr(gen, "_manual_col_descs", lambda: fake)
    assert gen._manual_col_desc("load_mlb_retrosheet_subset", "plays.gid", "mlb") == "the play's game"
    assert gen._manual_col_desc("load_mlb_retrosheet_subset", "plays.runs", "mlb") == "its own wording"
    assert gen._manual_col_desc("load_mlb_retrosheet_wpbl", "schedule.date", "mlb") == "the scheduled day"
    # A column with no text stays blank, so the coverage gate still names it.
    assert gen._manual_col_desc("load_mlb_retrosheet_subset", "plays.unknown", "mlb") == ""


def test_the_docs_drop_only_a_returns_table_that_ends_the_text():
    table = "| col_name | type | description |\n|:---|:---|:---|\n| gid | String | Game id. |"
    assert gen._RETURNS_TABLE_RE.sub("", f"One row per game.\n\n{table}\n") == "One row per game."
    squashed = " ".join(table.split())
    assert gen._RETURNS_TABLE_RE.sub("", f"One row per game. {squashed}") == "One row per game."
    after = f"{table}\n\nNull when unknown."
    assert gen._RETURNS_TABLE_RE.sub("", after) == after


def test_wrapped_descriptions_are_indented_past_their_key():
    """PyYAML accepts a quoted value that wraps back to its key's column. The YAML spec does not, and nor does
    the parser of sportsdataverse-js, which copies this file: 152 such lines stopped its weekly sync."""
    text = (gen.ROOT / "tools" / "codegen" / "manual_column_descriptions.yaml").read_text(encoding="utf-8")
    lines = text.splitlines()
    bad = [
        n + 1
        for _, block in yaml.compose(text, Loader=spec.YAML_LOADER).value
        for key, value in getattr(block, "value", ())
        for n in range(value.start_mark.line + 1, value.end_mark.line + 1)
        if value.style in ("'", '"') and lines[n].strip() and not lines[n].startswith(" " * (key.start_mark.column + 1))
    ]
    assert bad == []
