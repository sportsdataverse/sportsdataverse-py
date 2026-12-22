import ast
import gzip
import hashlib
import inspect
import io
import json
import re
import sqlite3
import tarfile
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
import yaml

from sdv_docs.index import Index
from sdv_docs.schema import ASSET, MANIFEST, RELEASE_ASSET
from sportsdataverse.discover import _FIELD_DESCRIPTIONS_SCHEMA, _LEAGUES, list_functions
from tools.codegen import build_docs_index as B
from tools.codegen import spec


def test_doc_anchors_maps_function_headings(tmp_path):
    root = tmp_path / "docs"
    (root / "nhl/reference/loaders").mkdir(parents=True)
    (root / "bchl").mkdir()
    (root / "nhl/reference/loaders/pbp.md").write_text(
        "# NHL\n\n## load_nhl_pbp\n\n### Returns {#load_nhl_pbp-returns}\n"
    )
    (root / "bchl/index.md").write_text("### bchl_pbp {#bchl_pbp}\n")
    (root / "index.md").write_text("## intro_fn\n")
    a = B.doc_anchors(root)
    assert a["load_nhl_pbp"] == "https://py.sportsdataverse.org/docs/nhl/reference/loaders/pbp#load_nhl_pbp"
    assert a["bchl_pbp"] == "https://py.sportsdataverse.org/docs/bchl#bchl_pbp"
    assert a["intro_fn"] == "https://py.sportsdataverse.org/docs/#intro_fn"
    assert "Returns" not in a


def test_doc_anchors_on_the_committed_tree_finds_split_loader_pages():
    assert B.doc_anchors()["load_nhl_pbp"].endswith("/docs/nhl/reference/loaders/pbp#load_nhl_pbp")


def test_header_comments_keep_the_espn_cdn_probe_matrix():
    notes = B.header_comments(B.G.ENDPOINTS / "espn_cdn.yaml")
    assert "include_prefixes" in notes and "playbyplay" in notes
    assert not notes.startswith("api:")


def test_endpoint_row_serializes_params():
    p = spec.Param(python_name="team_id", api="team", required=True, description="ESPN team id.")
    ep = SimpleNamespace(summary="Team roster.", short="team_roster", deprecated={}, path_params=[p], query_params=[])
    row = B.endpoint_row(
        "espn_site_v2", "https://x/{league}/teams/{team_id}/roster", ep, "espn_nba_team_roster", "", "https://spec"
    )
    assert row[:4] == ("espn_site_v2", "GET", "https://x/{league}/teams/{team_id}/roster", "Team roster.")
    assert json.loads(row[4]) == [
        {"name": "team_id", "api": "team", "type": "str", "required": True, "description": "ESPN team id."}
    ]
    assert row[5:] == ("espn_nba_team_roster", "", "codegen", "https://spec")


@pytest.fixture(scope="module")
def _codegen_wrappers():
    """One ``codegen_wrappers`` build (every league's views) shared by the tests below."""
    rows = B.Rows()

    def unexpected_render(*args, **kwargs):
        pytest.fail("Building the index should not construct template views")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(B.G, "_EndpointView", unexpected_render)
        return rows, B.codegen_wrappers("abc1234", rows)


@pytest.mark.xdist_group("docs_index_build")
def test_codegen_wrappers_cover_espn_and_flat(_codegen_wrappers):
    rows, w = _codegen_wrappers
    assert (w["espn_nba_team_roster"].kind, w["espn_nba_team_roster"].league) == ("espn", "nba")
    assert (w["wnba_stats_shotchartdetail"].kind, w["wnba_stats_shotchartdetail"].league) == ("flat", "wnba")
    assert sum(1 for x in w.values() if x.kind == "espn") > 3000
    cdn = [r for r in rows.endpoints if r[0] == "espn_cdn"]
    assert cdn and "playbyplay" in cdn[0][6]
    assert (
        cdn[0][8]
        == "https://github.com/sportsdataverse/sportsdataverse-py/blob/abc1234/tools/codegen/endpoints/espn_cdn.yaml"
    )
    roster = [r for r in rows.endpoints if r[0] == "espn_site_v2" and "espn_nba_team_roster" in r[5].split()]
    assert len(roster) == 1 and roster[0][2].startswith("https://site.api.espn.com/")
    shot = [r for r in rows.endpoints if r[0] == "wnba_stats" and r[5] == "wnba_stats_shotchartdetail"]
    assert len(shot) == 1 and shot[0][2].startswith("https://stats.wnba.com")


@pytest.mark.xdist_group("docs_index_build")
def test_soccer_wrapper_columns_come_from_the_sport_schema(_codegen_wrappers):
    """R858-2: the index keys a sport-overridden wrapper's returns schema by sport, as the docs do.

    ``epl`` has no per-league summary schema; keyed by its prefix the index would store the generic
    cross-league sections (``boxscore_player``, ``plays``) for a function that returns soccer ones.
    """
    _, w = _codegen_wrappers
    assert (w["espn_epl_summary"].league, w["espn_epl_summary"].schema_league) == ("epl", "soccer")
    assert w["espn_nba_summary"].schema_league == "nba"
    rows = B.Rows()
    B.python_columns({"espn_epl_summary": "epl"}, w, {}, rows)
    sections = {r[1] for r in rows.columns}
    assert {"lineups", "key_events", "commentary"} <= sections
    assert not sections & {"boxscore_player", "plays", "drives"}


FIX = Path(__file__).parent / "fixtures" / "docs_index"


def _tarball(files: dict) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(f"sdv-swagger-abc123/{name}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def test_parse_swagger_tarball_keeps_top_level_specs_only():
    mini = (FIX / "mini.openapi.yaml").read_bytes()
    specs = B.parse_swagger_tarball(
        _tarball(
            {
                "mini.openapi.yaml": mini,
                "README.md": b"# x",
                "notes.yaml": b"a: 1",
                "sub/other.openapi.yaml": mini,
                "broken.yaml": b"a: [1",
                "spec.json": b'{"swagger": "2.0", "paths": {"/x": {}}}',
            }
        )
    )
    assert sorted(specs) == ["mini.openapi.yaml", "spec.json"]


def test_openapi_rows_resolve_refs_and_servers():
    rows = B.Rows()
    B.openapi_rows({"mini.openapi.yaml": yaml.safe_load((FIX / "mini.openapi.yaml").read_text())}, "abc123", rows)
    ((api, method, path, summary, params_json, wrapper, notes, source, url),) = rows.endpoints
    assert (api, method, path, summary, wrapper, source) == (
        "Mini API",
        "GET",
        "https://api.example.com/v1/teams/{team_id}/roster",
        "Team roster",
        "",
        "openapi",
    )
    params = json.loads(params_json)
    assert [p["name"] for p in params] == ["team_id", "season"] and params[1]["required"] is True
    assert notes == "Returns the roster."
    assert url == "https://github.com/saiemgilani/sdv-swagger/blob/abc123/mini.openapi.yaml"


def test_openapi_operation_parameters_override_path_level_by_name_and_in():
    doc = {
        "openapi": "3.0.0",
        "paths": {
            "/t/{id}": {
                "parameters": [
                    {"name": "id", "in": "path", "required": True, "description": "path-level"},
                    {"name": "id", "in": "query", "description": "other location"},
                    {"$ref": "#/components/parameters/Missing"},
                ],
                "get": {
                    "parameters": [{"name": "id", "in": "path", "required": True, "description": "operation-level"}]
                },
                "delete": {},
            }
        },
    }
    rows = B.Rows()
    B.openapi_rows({"m.openapi.yaml": doc}, "abc", rows)
    by_method = {r[1]: json.loads(r[4]) for r in rows.endpoints}
    assert [(p["name"], p["in"], p["description"]) for p in by_method["GET"]] == [
        ("id", "path", "operation-level"),
        ("id", "query", "other location"),
    ]
    assert len(by_method["DELETE"]) == 2  # no override: both path-level entries kept, unusable ones dropped


def test_parse_pkgdown_llms_reads_the_package_index_only():
    rows = B.Rows()
    n = B.parse_pkgdown_llms("hoopR", (FIX / "hoopr_llms_excerpt.txt").read_text(encoding="utf-8"), rows)
    assert n == 3
    assert rows.functions[0] == (
        "load_nba_pbp",
        "r",
        "hoopR",
        None,
        None,
        "function",
        "NBA Data Functions",
        "Load hoopR NBA play-by-play",
        None,
        "https://hoopR.sportsdataverse.org/reference/load_nba_pbp.md",
    )
    assert rows.functions[1][0] == "load_nba_team_box" and rows.functions[1][7] == "Load hoopR NBA play-by-play"
    assert rows.functions[2][7] == "Update or create a hoopR NBA play-by-play database"


@pytest.fixture(scope="module")
def offline_index(tmp_path_factory):
    out = tmp_path_factory.mktemp("offline-index")
    db = B.build(out, offline=True)
    assert db == out / ASSET
    return db


@pytest.mark.xdist_group("docs_index_build")
def test_offline_build_end_to_end(offline_index, request):
    db = offline_index
    _assert_manifest_describes_the_gz(db.parent, db)
    con = sqlite3.connect(db)
    request.addfinalizer(con.close)

    def one(sql, *args):
        return con.execute(sql, args).fetchone()

    assert one("SELECT kind, league, doc_url FROM functions WHERE name='load_nhl_pbp' AND lang='python'") == (
        "loader",
        "nhl",
        "https://py.sportsdataverse.org/docs/nhl/reference/loaders/pbp#load_nhl_pbp",
    )
    assert one("SELECT type FROM columns WHERE function='load_nhl_pbp' AND name='event_type'") == ("String",)
    assert one("SELECT count(*) FROM columns WHERE function='load_cfb_drives' AND name='drive_id'") == (1,)
    assert one("SELECT tag, min_season FROM datasets WHERE loader='load_nhl_shifts'") == ("nhl_shifts", 2010)
    assert one(
        "SELECT r_function, match FROM equivalents WHERE py_function='load_nfl_pbp' AND r_package='nflreadr'"
    ) == ("load_pbp", "alias")
    assert one("SELECT match FROM equivalents WHERE py_function='load_nba_pbp' AND r_package='hoopR'") == ("identity",)
    assert one("SELECT kind, league FROM functions WHERE name='espn_nba_team_roster'") == ("espn", "nba")
    assert one("SELECT kind, league FROM functions WHERE name='wnba_stats_shotchartdetail'") == ("flat", "wnba")
    # A spec-only fallback row loses the callable's signature and Python-specific keyword arguments.
    for leaf in ("nba", "wnba", "nbagl"):
        name = f"{leaf}_stats_leaguedashplayerstats"
        module, signature = one("SELECT module, signature FROM functions WHERE name=?", name)
        assert module == f"sportsdataverse.{leaf}.{leaf}_stats"
        assert signature.startswith(f"{name}(")
        assert one("SELECT default_value FROM params WHERE function=? AND name='return_parsed'", name) == ("True",)
    assert one("SELECT count(*) FROM functions WHERE name IN ('Any', 'Booster', 'overload')") == (0,)
    assert one("SELECT count(*) FROM params WHERE function='load_nhl_pbp' AND name='seasons'") == (1,)
    assert "--offline" in one("SELECT value FROM meta WHERE key='skipped'")[0]
    counts = {
        t: one(f"SELECT count(*) FROM {t}")[0]
        for t in ("functions", "columns", "endpoints", "datasets", "equivalents", "search")
    }
    assert counts["functions"] > 3000 and counts["columns"] > 10000 and counts["endpoints"] > 300
    assert counts["datasets"] >= 300 and counts["equivalents"] > 100 and counts["search"] > counts["columns"]
    assert one("SELECT count(*) FROM functions WHERE lang='r'") == (0,)
    assert one("SELECT module FROM functions WHERE name='find_team'") == ("sportsdataverse.find",)
    _assert_field_descriptions(pl.read_parquet(db.parent / "field_descriptions.parquet"), counts["columns"])


@pytest.mark.xdist_group("docs_index_build")
@pytest.mark.parametrize(
    ("league", "name", "page"),
    [
        ("nba", "espn_nba_team_roster", "nba/reference/site/team"),
        ("nba", "espn_nba_team_record", "nba/reference/site/team"),
        ("nba", "espn_nba_team", "nba/reference/site/team"),
        ("nhl", "load_nhl_pbp", "nhl/reference/loaders/pbp"),
        ("nhl", "load_nhl_pbp_full", "nhl/reference/loaders/pbp"),
    ],
)
def test_public_discovery_path(offline_index, league, name, page):
    """The callable, generated page and searchable local index must describe the same call."""
    assert name in list_functions(league, search=name)
    fn = getattr(import_module(f"sportsdataverse.{league}"), name)
    signature = inspect.signature(fn)
    params = {p.name: p for p in signature.parameters.values() if p.kind not in (p.VAR_KEYWORD, p.VAR_POSITIONAL)}
    with Index(offline_index) as index:
        (row,) = index.functions(name, lang="python")
        assert (row["module"], row["league"], row["signature"]) == (fn.__module__, league, name + str(signature))
        assert row["doc_url"] == f"https://py.sportsdataverse.org/docs/{page}#{name}"
        assert [(p["name"], p["required"], p["default_value"]) for p in index.params(name)] == [
            (p.name, p.default is p.empty, None if p.default is p.empty else repr(p.default)) for p in params.values()
        ]

        doc = (B.DOCS_ROOT / f"{page}.md").read_text(encoding="utf-8")
        section = doc.split(f"\n## {name}\n")[1].split("\n## ")[0]
        (example,) = re.findall(r"```python\n(.*?)\n```", section, re.S)
        assert example in inspect.getdoc(fn)
        call = ast.parse(example, mode="eval").body
        assert isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == name
        # **kwargs accepts misspellings during bind. Require the public keyword names explicitly.
        assert all(kw.arg in params for kw in call.keywords)
        bound = signature.bind(
            *map(ast.literal_eval, call.args), **{kw.arg: ast.literal_eval(kw.value) for kw in call.keywords}
        )

        if league == "nhl":
            assert row["kind"] == "loader"
            (dataset,) = [d for d in index.datasets(league=league) if d["loader"] == name]
            assert dataset["tag"] == "nhl_pbp_full"  # both public names point at the same release
            assert dataset["url_template"] in section
            assert bound.arguments["seasons"] >= dataset["min_season"]
        else:
            assert row["kind"] == "espn"
            (endpoint,) = [ep for ep in index.endpoints(name, api="espn_site_v2") if name in ep["wrapper"].split()]
            api_params = json.loads(endpoint["params_json"])
            documented = re.findall(r"^\| `(\w+)` \| `(\w+)` \| [^|]*\| (`Y`|) \|", section, re.M)
            assert [(api, py, bool(required)) for api, py, required in documented] == [
                (p["api"], p["name"], p["required"]) for p in api_params
            ]
            assert [(p["name"], p["required"]) for p in api_params] == [
                (p.name, p.default is p.empty)
                for p in params.values()
                if p.name not in {"return_as_pandas", "return_parsed"}
            ]
            if name == "espn_nba_team_record":
                assert "Deprecated" in row["summary"] and "espn_nba_team" in row["summary"]
                assert "Deprecated" in section and "(team.md#espn_nba_team)" in section
                assert "Deprecated" in endpoint["summary"] and "``team``" in endpoint["summary"]


def _assert_field_descriptions(df: pl.DataFrame, columns: int):
    """The published column table: every indexed column once, typed and described as its reference page shows it."""
    assert dict(df.schema) == _FIELD_DESCRIPTIONS_SCHEMA and df.height == columns
    assert df.select("function", "section", "field").is_duplicated().sum() == 0
    assert set(df["kind"]) == {"loader", "espn", "flat", "function"}
    assert set(df["league"].drop_nulls()) == set(_LEAGUES)
    assert df["description"].null_count() < 0.05 * df.height  # 10,388 of 229,478 on 2026-12-22
    for fn, page in _PAGES.items():
        got = df.filter(pl.col("function") == fn).select("field", "data_type", pl.col("description").fill_null(""))
        assert got.rows() == _page_columns(page, fn), fn


# One function of each kind, and the three whose descriptions the index used to miss: a competition's wrapper
# (described under its base wrapper) and two that return several tables (described per table).
_PAGES = {
    "load_nfl_pbp": "nfl/reference/loaders",
    "nba_stats_leaguedashplayerstats": "nba/reference",
    "rolling_windows": "reference/python-helpers",
    "fiba_eurobasket_player_box": "fiba_hub/reference",
    "espn_cfb_summary": "cfb/reference",
    "espn_epl_summary": "epl/reference",
}


def _page_columns(where: str, fn: str) -> list[tuple[str, str, str]]:
    """``(field, type, description)`` of every returns-table row in ``fn``'s section of the committed reference."""
    heading = re.compile(rf"^(#{{2,3}}) {fn}(?: {{#{fn}}})?$", re.M)
    (section,) = [
        re.split(rf"^{m[1]} ", text[m.end() :], maxsplit=1, flags=re.M)[0]
        for text in (p.read_text(encoding="utf-8") for p in sorted((B.DOCS_ROOT / where).rglob("*.md")))
        for m in heading.finditer(text)
    ]
    out: list[tuple[str, str, str]] = []
    for table in section.split("| col_name | type | description |\n|---|---|---|\n")[1:]:
        for line in table.split("\n\n")[0].splitlines():
            name, dtype, desc = (c.strip().replace("\\|", "|") for c in re.split(r"(?<!\\)\|", line)[1:-1])
            out.append((name.strip("`"), dtype, desc))
    return out


def test_parse_pkgdown_llms_reads_inline_colon_titles():
    # pkgdown's other layout (r.sportsdataverse.org, 2026-10-05): the title follows the colon on the same line.
    text = (
        "# sportsdataverse\n\n# Package index\n\n## All functions\n\n"
        "- [`sportsdataverse_update()`](https://r.sportsdataverse.org/reference/sportsdataverse_update.md)\n"
        "  : Update sportsdataverse packages\n"
        "- [`sportsdataverse_logo()`](https://r.sportsdataverse.org/reference/sportsdataverse_logo.md)\n"
        "  : The sportsdataverse logo, using **ASCII** or Unicode characters\n"
    )
    rows = B.Rows()
    assert B.parse_pkgdown_llms("sportsdataverse", text, rows) == 2
    assert [(f[0], f[6], f[7]) for f in rows.functions] == [
        ("sportsdataverse_update", "All functions", "Update sportsdataverse packages"),
        ("sportsdataverse_logo", "All functions", "The sportsdataverse logo, using **ASCII** or Unicode characters"),
    ]


def test_parse_pkgdown_llms_joins_wrapped_bold_titles():
    # Real hoopR excerpt (2026-10-05): a long bold title wraps onto a second line.
    text = (
        "# hoopR\n\n# Package index\n\n## ESPN MBB\n\n"
        "- [`espn_mbb_rankings()`](https://hoopR.sportsdataverse.org/reference/espn_mbb_rankings.md)\n"
        "  :\n\n"
        "  **Get men's college basketball AP and Coaches Poll rankings from\n"
        "  ESPN**\n\n"
        "- [`espn_mbb_scoreboard()`](https://hoopR.sportsdataverse.org/reference/espn_mbb_scoreboard.md)\n"
        "  :\n\n"
        "  **Get ESPN men's college basketball schedule for a specific year**\n"
    )
    rows = B.Rows()
    assert B.parse_pkgdown_llms("hoopR", text, rows) == 2
    assert [(f[0], f[7]) for f in rows.functions] == [
        ("espn_mbb_rankings", "Get men's college basketball AP and Coaches Poll rankings from ESPN"),
        ("espn_mbb_scoreboard", "Get ESPN men's college basketball schedule for a specific year"),
    ]


def test_parse_pkgdown_llms_keeps_the_first_listing_of_a_page():
    # pkgdown lists some help pages in two sections; one row per (package, name), first section wins.
    item = "- [`load_x()`](https://example.test/reference/load_x.md)\n  : Load x\n"
    text = "# p\n\n# Package index\n\n## Loaders\n\n" + item + "\n## All functions\n\n" + item
    rows = B.Rows()
    assert B.parse_pkgdown_llms("p", text, rows) == 1
    assert [(f[0], f[6]) for f in rows.functions] == [("load_x", "Loaders")]


def test_parse_pkgdown_llms_fails_when_aliases_go_unparsed():
    text = (
        "# p\n\n# Package index\n\n## Loaders\n\n"
        "- [`load_a()`](https://example.test/reference/load_a.md)\n  : Load a\n"
        "- [`load_b()`](https://example.test/reference/load_b.md)\n"
        "- [`load_c()`](https://example.test/reference/load_c.md)\n  : Load c\n"
    )
    with pytest.raises(RuntimeError, match=r"p: 1 of 3 pkgdown aliases unparsed .*load_b"):
        B.parse_pkgdown_llms("p", text, B.Rows())


def _assert_manifest_describes_the_gz(out, db):
    # The manifest describes what clients download (the gz); db_* describe the file they install.
    gz = (out / RELEASE_ASSET).read_bytes()
    manifest = json.loads((out / MANIFEST).read_text())
    assert (manifest["sha256"], manifest["size"]) == (hashlib.sha256(gz).hexdigest(), len(gz))
    assert (manifest["db_sha256"], manifest["db_size"]) == (
        hashlib.sha256(db.read_bytes()).hexdigest(),
        db.stat().st_size,
    )
    assert gzip.decompress(gz) == db.read_bytes()


def _meta_rows():
    return B.Rows(meta={"schema_version": "1", "built_at": "2026-01-01T00:00:00Z", "sdv_py_commit": "abc"})


def test_write_failure_leaves_no_manifest_or_tmp(tmp_path):
    (tmp_path / MANIFEST).write_text("{}")  # a previous release's manifest
    rows = _meta_rows()
    rows.functions.append(("too", "few"))  # wrong tuple width -> the insert raises
    with pytest.raises(sqlite3.Error):
        B.write(rows, tmp_path)
    assert not (tmp_path / MANIFEST).exists() and not list(tmp_path.glob("*.tmp"))


def test_write_over_previous_release_refreshes_manifest(tmp_path):
    B.write(_meta_rows(), tmp_path)
    rows = _meta_rows()
    rows.meta["extra"] = "x" * 50_000  # make the second DB differ in size and content
    db = B.write(rows, tmp_path)
    _assert_manifest_describes_the_gz(tmp_path, db)
    assert not list(tmp_path.glob("*.tmp"))


def _stub_offline_parts(monkeypatch):
    for name in ("codegen_wrappers", "python_functions"):
        monkeypatch.setattr(B, name, lambda *a, **k: {})
    monkeypatch.setattr(B, "doc_anchors", lambda: {})
    monkeypatch.setattr(B, "python_columns", lambda *a, **k: None)


def test_online_build_adds_swagger_and_pkgdown_rows(tmp_path, monkeypatch, request):
    _stub_offline_parts(monkeypatch)
    monkeypatch.setattr(B, "swagger_sha", lambda: "deadbeef")
    monkeypatch.setattr(B, "fetch_swagger", lambda sha: {})
    monkeypatch.setattr(B, "R_LLMS", {"hoopR": "https://example.test/llms.txt"})
    llms = "# hoopR\n\n# Package index\n\n## Loaders\n\n- [`load_x()`](https://example.test/reference/load_x.md)\n  : Load x\n"
    monkeypatch.setattr(B, "http_get", lambda url, *a, **k: llms.encode())
    db = B.build(tmp_path, offline=False)
    con = sqlite3.connect(db)
    request.addfinalizer(con.close)
    meta = dict(con.execute("SELECT key, value FROM meta"))
    assert meta["sdv_swagger_sha"] == "deadbeef" and "pkgdown_fetched" in meta and "skipped" not in meta
    assert con.execute("SELECT summary FROM functions WHERE lang='r' AND name='load_x'").fetchone() == ("Load x",)


def test_online_build_raises_when_llms_parses_to_nothing(tmp_path, monkeypatch):
    _stub_offline_parts(monkeypatch)
    monkeypatch.setattr(B, "swagger_sha", lambda: "deadbeef")
    monkeypatch.setattr(B, "fetch_swagger", lambda sha: {})
    monkeypatch.setattr(B, "R_LLMS", {"hoopR": "https://example.test/llms.txt"})
    monkeypatch.setattr(B, "http_get", lambda url, *a, **k: b"# nothing here\n")
    with pytest.raises(RuntimeError, match="https://example.test/llms.txt"):
        B.build(tmp_path, offline=False)
    assert not (tmp_path / MANIFEST).exists()


def test_main_writes_index_and_prints_summary(tmp_path, monkeypatch, capsys):
    seen = {}

    def fake_build(out, offline=False):
        seen["offline"] = offline
        return B.write(_meta_rows(), out)

    monkeypatch.setattr(B, "build", fake_build)
    assert B.main(["--out", str(tmp_path), "--offline"]) == 0
    assert seen["offline"] is True and (tmp_path / MANIFEST).exists()
    assert capsys.readouterr().out.startswith(f"wrote {tmp_path / ASSET}")


def test_an_enum_gets_one_signature_in_the_index_on_every_python(monkeypatch):
    """PRE-1008 docs nit: the index read ``inspect.signature`` directly, so an Enum's row differed on 3.10. It goes
    through the docs renderer's normalization; the 3.10 signature is served so this goes red on 3.13 too."""
    import enum
    import inspect

    from sportsdataverse.mbb.mbb_ncaa_models import Direction
    from tools.codegen import build_docs_index as B

    old = inspect.Signature([inspect.Parameter("value", inspect.Parameter.POSITIONAL_OR_KEYWORD)])
    real = inspect.signature
    monkeypatch.setattr(
        inspect, "signature", lambda o, *a, **k: old if isinstance(o, enum.EnumMeta) else real(o, *a, **k)
    )
    rows = B.Rows()
    B._add_python(rows, "Direction", Direction, "mbb", {}, {}, {})
    assert any("Direction(*values)" in str(r) for r in rows.functions)


def test_index_uses_unescaped_callable_metadata():
    from sportsdataverse.discover import list_functions
    from tools.codegen.autodoc import describe_callable

    view = describe_callable(list_functions)
    rows = B.Rows()
    B._add_python(rows, "list_functions", list_functions, None, {}, {}, {})
    assert rows.functions[0][8] == f"list_functions{view['signature']}"
    league = view["params"][0]
    assert league["name"] == "league" and league["type"] == "str | None"
    assert rows.params[0] == ("list_functions", "league", "str | None", 0, "None", league["description"])


def test_venue_weather_functions_are_indexed_with_their_columns():
    """Not exported at the top level, so only the package's own ``__all__`` finds them."""
    from sportsdataverse import venues

    rows = B.Rows()
    funcs = B.python_functions({}, {}, {}, rows)
    assert set(venues.__all__) <= set(funcs)
    B.python_columns({n: funcs[n] for n in venues.__all__}, {}, {}, rows)
    assert {row[0] for row in rows.columns} == set(venues.__all__)
