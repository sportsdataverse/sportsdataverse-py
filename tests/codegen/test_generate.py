import importlib
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tests.conftest import skip_if_no_live
from tools.codegen import generate


def _load(mod_path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, mod_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_build_emits_one_module_per_league(espn_ext_dir):
    from tools.codegen import spec

    prefixes = {lg.prefix for lg in spec.load_leagues(generate.ENDPOINTS / "leagues.yaml").leagues}
    assert len(prefixes) >= 30  # A-L54: every league in leagues.yaml, not 8 hard-coded ones
    assert {p.name for p in espn_ext_dir.glob("*_espn_ext.py")} == {f"{p}_espn_ext.py" for p in prefixes}


def test_generated_nba_module_imports_and_exposes_functions(espn_ext_dir):
    mod = _load(espn_ext_dir / "nba_espn_ext.py", "_gen_nba")
    assert hasattr(mod, "espn_nba_scoreboard")
    assert hasattr(mod, "espn_nba_teams_site")
    assert hasattr(mod, "espn_nba_standings")
    assert "espn_nba_scoreboard" in mod.__all__


def test_generated_function_builds_correct_url_and_strips_none(espn_ext_dir):
    mod = _load(espn_ext_dir / "nba_espn_ext.py", "_gen_nba2")

    class FakeResp:
        def json(self):
            return {"events": []}

    with patch("sportsdataverse._codegen_runtime.download", return_value=FakeResp()) as dl:
        # return_parsed=False: this test is about URL/param construction, so we
        # want the raw payload passed through (0.0.54 default is the DataFrame).
        out = mod.espn_nba_scoreboard(dates="20240115", return_parsed=False)
    assert out == {"events": []}
    called = dl.call_args.kwargs
    assert called["url"] == "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"
    assert called["params"] == {"dates": "20240115", "limit": 500}  # None week/seasontype/groups stripped


def test_returns_schema_resolves_for_authored_endpoints():
    from tools.codegen import spec

    for name in ("scoreboard", "teams", "standings", "leaders", "team_roster"):
        d = spec._read_yaml(Path(f"tools/codegen/schemas/{name}.yaml"))
        assert d["columns"], f"{name} schema has no columns"
        if name == "scoreboard":  # parser-derived columns; descriptions are filled at render time
            continue
        assert all(c["description"] for c in d["columns"]), f"{name} has blank descriptions"


def test_summary_schema_has_frames():
    from tools.codegen import spec

    d = spec._read_yaml(Path("tools/codegen/schemas/summary.yaml"))
    assert d["kind"] == "frames"
    assert any(f["section"] == "boxscore_player" for f in d["frames"])
    assert all(f["columns"] for f in d["frames"] if f["section"] in ("header", "game_info"))


def test_standings_uses_alt_host(espn_ext_dir):
    mod = _load(espn_ext_dir / "nba_espn_ext.py", "_gen_nba3")

    class FakeResp:
        def json(self):
            return {}

    with patch("sportsdataverse._codegen_runtime.download", return_value=FakeResp()) as dl:
        mod.espn_nba_standings(season=2024)
    assert dl.call_args.kwargs["url"] == "https://site.api.espn.com/apis/v2/sports/basketball/nba/standings"


# ===========================================================================
# refresh_autodoc_schemas -- prune guard
# ===========================================================================


def _autodoc_tree(tmp_path: Path) -> Path:
    """Three committed schemas: in-scope, removed, and hand-authored."""
    d = tmp_path / "autodoc" / "nfl"
    d.mkdir(parents=True)
    (d / "boom.yaml").write_text("schema: boom\nkind: dataframe\ncolumns: []\n", encoding="utf-8")
    (d / "removed.yaml").write_text("schema: removed\nkind: dataframe\ncolumns: []\n", encoding="utf-8")
    (d / "handmade.yaml").write_text("schema: handmade\nhand_authored: true\ncolumns: []\n", encoding="utf-8")
    return d


def test_autodoc_prune_keeps_in_scope_schema_whose_capture_failed(tmp_path, monkeypatch, capsys):
    """A failed capture must NOT delete a still-documented function's schema.

    "Did not capture this run" is not "no longer exists" -- a rate limit, an
    off-season endpoint or an unreachable host fails the call while the function
    stays in the autodoc set. Deleting on that condition silently drops a
    rendered Returns table, so only a name that left the set may be pruned.
    """
    d = _autodoc_tree(tmp_path)

    def boom():
        raise RuntimeError("simulated rate limit")

    stub = SimpleNamespace(boom=boom)
    monkeypatch.setattr(generate, "_AUTODOC_SCHEMA_DIR", tmp_path / "autodoc")
    monkeypatch.setattr(generate, "_autodoc_names_by_scope", lambda: {"nfl": ["boom"]})
    monkeypatch.setattr(generate, "_autodoc_example_args", lambda: {})
    monkeypatch.setattr(importlib, "import_module", lambda name: stub)

    assert generate.refresh_autodoc_schemas() == 0

    assert (d / "boom.yaml").exists(), "in-scope function whose capture failed was pruned"
    assert (d / "handmade.yaml").exists(), "hand-authored schema was pruned"
    assert not (d / "removed.yaml").exists(), "schema for a name outside the set was not pruned"

    out = capsys.readouterr().out
    assert "1 pruned" in out and "1 kept (in scope, capture failed)" in out


# ===========================================================================
# refresh_autodoc_schemas -- one capture is not the whole schema
# ===========================================================================


def _capture(tmp_path: Path, monkeypatch, committed, frame) -> dict:
    """Run the capture over one stubbed ``nfl.f`` returning ``frame``; return the written YAML."""
    import yaml

    d = tmp_path / "autodoc" / "nfl"
    d.mkdir(parents=True)
    if committed is not None:
        (d / "f.yaml").write_text(yaml.safe_dump(committed, sort_keys=False), encoding="utf-8")
    monkeypatch.setattr(generate, "_AUTODOC_SCHEMA_DIR", tmp_path / "autodoc")
    monkeypatch.setattr(generate, "_autodoc_names_by_scope", lambda: {"nfl": ["f"]})
    monkeypatch.setattr(generate, "_autodoc_example_args", lambda: {})
    monkeypatch.setattr(importlib, "import_module", lambda name: SimpleNamespace(f=lambda: frame))
    assert generate.refresh_autodoc_schemas() == 0
    return yaml.safe_load((d / "f.yaml").read_text(encoding="utf-8"))


def _cols(*pairs) -> list:
    return [{"name": n, "type": t, "description": ""} for n, t in pairs]


def test_autodoc_capture_retains_committed_columns_absent_from_fresh_frame(tmp_path, monkeypatch):
    """A column the live call did not return this time stays, in committed order.

    One call is one moment: an off-season scoreboard has no ``home_team_score``
    and a pre-tournament schedule no ``tournament_id``. Overwriting with that
    frame dropped 33 columns across 11 schemas on the 2026-09-17 capture and
    orphaned their rendered descriptions. New columns still append.
    """
    import polars as pl

    committed = {
        "schema": "f",
        "kind": "dataframe",
        "columns": _cols(("a", "integer"), ("b", "integer"), ("c", "character")),
    }
    out = _capture(tmp_path, monkeypatch, committed, pl.DataFrame({"a": [1], "c": ["x"], "d": [2.0]}))
    assert [c["name"] for c in out["columns"]] == ["a", "b", "c", "d"]
    assert out["columns"][3]["type"] == "double"


def test_autodoc_capture_keeps_committed_type_for_all_null_and_list_columns(tmp_path, monkeypatch):
    """An all-null fresh column carries no type evidence, and a list column stays ``list``.

    ``rank_delta`` is null before the season and ``highlights`` is empty on most
    days; inferring from those rows wrote ``character`` over ``integer`` on 20
    columns. ``_pl_to_doc_type`` maps ``List(Int64)`` to ``list``, not its inner type.
    """
    import polars as pl

    committed = {"schema": "f", "kind": "dataframe", "columns": _cols(("x", "integer"), ("y", "list"))}
    frame = pl.DataFrame({"x": pl.Series([None, None], dtype=pl.Null), "y": [[1, 2], [3]]})
    out = _capture(tmp_path, monkeypatch, committed, frame)
    assert {c["name"]: c["type"] for c in out["columns"]} == {"x": "integer", "y": "list"}


def test_autodoc_capture_keeps_list_and_date_against_a_pandas_object_column(tmp_path, monkeypatch):
    """A pandas list, dict or ``datetime.date`` column is ``object``; that is no evidence against ``list`` /
    ``struct`` / ``date``."""
    import datetime

    import pandas as pd

    committed = {"schema": "f", "kind": "dataframe", "columns": _cols(("y", "list"), ("s", "struct"), ("d", "date"))}
    frame = pd.DataFrame(
        {"y": [[1, 2], [3]], "s": [{"id": 1}, {"id": 2}], "d": [datetime.date(2026, 1, 1), datetime.date(2026, 1, 2)]}
    )
    out = _capture(tmp_path, monkeypatch, committed, frame)
    assert {c["name"]: c["type"] for c in out["columns"]} == {"y": "list", "s": "struct", "d": "date"}


def test_sport_specific_schemas_carry_the_parsed_types():
    """Each soccer/cricket schema's column names, order and types are what ``--schemas`` derives from the
    committed captures now, so a stale type (soccer summary ``opponent`` documented ``integer`` while it
    parses to a Struct) fails here, not only when the reference pages are regenerated."""
    import yaml

    docs = generate._sport_specific_schema_docs()
    assert len(docs) >= 8  # soccer + cricket schedule, summary, standings, ...
    stale = {
        (path.parent.name, path.stem): doc
        for path, doc in docs
        if yaml.safe_load(path.read_text(encoding="utf-8")) != doc
    }
    assert stale == {}


def test_autodoc_capture_overwrites_a_list_with_a_populated_scalar(tmp_path, monkeypatch):
    """A committed ``list`` is not sticky: a populated polars ``Int64`` capture wins."""
    import polars as pl

    committed = {"schema": "f", "kind": "dataframe", "columns": _cols(("y", "list"))}
    out = _capture(tmp_path, monkeypatch, committed, pl.DataFrame({"y": [1, 2]}))
    assert out["columns"] == _cols(("y", "integer"))


def test_autodoc_capture_keeps_real_dtype_change(tmp_path, monkeypatch):
    """A populated fresh column with a different scalar type IS a change and wins."""
    import polars as pl

    committed = {"schema": "f", "kind": "dataframe", "columns": _cols(("z", "character"))}
    out = _capture(tmp_path, monkeypatch, committed, pl.DataFrame({"z": [1, None]}))
    assert out["columns"] == _cols(("z", "integer"))


def test_autodoc_capture_never_overwrites_hand_authored_schema(tmp_path, monkeypatch, capsys):
    """``hand_authored: true`` exempts a schema from the write, not just the prune (#483)."""
    import polars as pl

    committed = {"schema": "f", "kind": "dataframe", "hand_authored": True, "columns": _cols(("k", "integer"))}
    out = _capture(tmp_path, monkeypatch, committed, pl.DataFrame({"other": ["v"]}))
    assert out == committed
    assert "1 hand_authored kept" in capsys.readouterr().out


def test_autodoc_capture_summary_reports_thin_capture(tmp_path, monkeypatch, capsys):
    """The summary line must make a thin capture visible, like #483's kept count."""
    import polars as pl

    committed = {
        "schema": "f",
        "kind": "dataframe",
        "columns": _cols(("a", "integer"), ("b", "integer"), ("c", "list")),
    }
    frame = pl.DataFrame({"a": pl.Series([None], dtype=pl.Null), "c": [[1]], "n": [1]})
    _capture(tmp_path, monkeypatch, committed, frame)
    out = capsys.readouterr().out
    assert "1 captured" in out
    assert "1 columns retained (absent from capture)" in out
    # ``c`` is a list on both sides (no longer a preserved type); only all-null ``a`` is
    assert "1 types preserved (no type evidence)" in out
    assert "autodoc merge nfl.f: 1 new, 1 retained, 1 types preserved" in out


def test_loader_schema_refresh_keeps_the_derived_play_id(tmp_path, monkeypatch):
    """A ``play_id_from_id`` loader documents ``play_id`` right after ``id``; a footer that ships one is kept."""
    import polars as pl
    import yaml

    from tools.codegen import spec

    cols = {"pbp_2026.parquet": ["game_id", "id", "text"], "own_2026.parquet": ["id", "text", "play_id"]}

    def fake_schema(url):
        name = url.rsplit("/", 1)[-1]
        if name not in cols:
            raise FileNotFoundError(url)
        return {c: pl.String if c == "text" else pl.Int64 for c in cols[name]}

    rel = spec.ReleasesConfig(
        bases={"b": "https://example.invalid/"},
        loaders=[
            spec.Loader(
                fn=f"load_{n}", league="nba", base="b", url=f"{n}_{{season}}.parquet", tag="t", play_id_from_id=True
            )
            for n in ("pbp", "own")
        ],
    )
    monkeypatch.setattr(generate, "ENDPOINTS", tmp_path / "endpoints")
    monkeypatch.setattr(generate.spec, "load_releases", lambda path: rel)
    monkeypatch.setattr(generate, "_remote_parquet_schema", fake_schema)

    assert generate.refresh_loader_schemas() == 0

    written = yaml.safe_load((tmp_path / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))
    assert written["load_pbp"] == [
        {"name": "game_id", "type": "Int64"},
        {"name": "id", "type": "Int64"},
        {"name": "play_id", "type": "Int64"},
        {"name": "text", "type": "String"},
    ]
    assert [c["name"] for c in written["load_own"]] == ["id", "text", "play_id"]


def test_loader_schema_refresh_captures_the_richest_season(tmp_path, monkeypatch):
    """Capture the season with the most columns, not the newest one that resolves.

    Mid-season the newest asset is partial: in September 2026
    ``load_cfb_game_rosters`` had 73 columns for 2026 and 77 for 2025, so taking
    the newest season dropped the 2025-only ``draft_*`` columns from the docs.
    A tie goes to the newer season, and an unpublished season (fsspec's 404 is
    ``FileNotFoundError``) is skipped.
    """
    import polars as pl
    import yaml

    from tools.codegen import spec

    cols = {
        # partial newest season: fewer columns than the full prior season
        "rich_2026.parquet": ["a", "b"],
        "rich_2025.parquet": ["a", "b", "draft_round"],
        "rich_2024.parquet": ["a", "b"],
        # tie between 2025 and 2023; 2026 and 2024 raise
        "tie_2025.parquet": ["a", "new"],
        "tie_2023.parquet": ["a", "old"],
        "tie_2022.parquet": ["a"],
    }

    def fake_schema(url):
        name = url.rsplit("/", 1)[-1]
        if name not in cols:
            raise FileNotFoundError(url)
        return {c: pl.Int64 for c in cols[name]}

    rel = spec.ReleasesConfig(
        bases={"b": "https://example.invalid/"},
        loaders=[
            spec.Loader(fn="load_rich", league="cfb", base="b", url="rich_{season}.parquet", tag="t"),
            spec.Loader(fn="load_tie", league="cfb", base="b", url="tie_{season}.parquet", tag="t"),
        ],
    )
    monkeypatch.setattr(generate, "ENDPOINTS", tmp_path / "endpoints")
    monkeypatch.setattr(generate.spec, "load_releases", lambda path: rel)
    monkeypatch.setattr(generate, "_remote_parquet_schema", fake_schema)

    assert generate.refresh_loader_schemas() == 0

    written = yaml.safe_load((tmp_path / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))
    assert [c["name"] for c in written["load_rich"]] == ["a", "b", "draft_round"], "richest season not captured"
    assert [c["name"] for c in written["load_tie"]] == ["a", "new"], "tie did not go to the newest season"


def _fake_releases(monkeypatch, tmp_path, files, fns):
    """Point the loader-schema refresh at ``files`` (asset name -> columns), one loader per ``load_<n>``."""
    import polars as pl

    from tools.codegen import spec

    def fake_schema(url):
        name = url.rsplit("/", 1)[-1]
        if name not in files:
            raise FileNotFoundError(url)
        return {c: pl.Int64 for c in files[name]}

    rel = spec.ReleasesConfig(
        bases={"b": "https://example.invalid/"},
        loaders=[spec.Loader(fn=fn, league="nfl", base="b", url=f"{fn}_{{season}}.parquet", tag="t") for fn in fns],
    )
    (tmp_path / "schemas").mkdir()
    monkeypatch.setattr(generate, "ENDPOINTS", tmp_path / "endpoints")
    monkeypatch.setattr(generate.spec, "load_releases", lambda path: rel)
    monkeypatch.setattr(generate, "_remote_parquet_schema", fake_schema)
    generate.loader_schemas.cache_clear()  # read the tmp file, not the warm repo one
    return tmp_path / "schemas" / "loader_schemas.yaml"


def test_loader_schema_refresh_reads_a_season_named_for_next_year(tmp_path, monkeypatch):
    """A winter season is named for the year it ends in, so in December its files carry next year's number."""
    import yaml

    this_year = generate.date.today().year
    files = {f"load_a_{this_year}.parquet": ["a"], f"load_a_{this_year + 1}.parquet": ["a", "shot_value"]}
    dest = _fake_releases(monkeypatch, tmp_path, files, ["load_a"])

    assert generate.refresh_loader_schemas() == 0
    assert [c["name"] for c in yaml.safe_load(dest.read_text(encoding="utf-8"))["load_a"]] == ["a", "shot_value"]


def test_loader_schema_refresh_lists_both_depth_chart_layouts(tmp_path, monkeypatch):
    """The 2025 depth-chart file shares only gsis_id with the older ones: the richest season alone hides the newest."""
    import yaml

    files = {
        "load_nfl_depth_charts_2025.parquet": ["dt", "gsis_id"],
        "load_nfl_depth_charts_2024.parquet": ["season", "week", "gsis_id"],
    }
    dest = _fake_releases(monkeypatch, tmp_path, files, ["load_nfl_depth_charts"])

    assert generate.refresh_loader_schemas() == 0
    written = yaml.safe_load(dest.read_text(encoding="utf-8"))["load_nfl_depth_charts"]
    assert [c["name"] for c in written] == ["dt", "gsis_id", "season", "week"]


def test_audit_loader_columns_names_an_unlisted_published_column(tmp_path, monkeypatch, capsys):
    """A column in the published file but not in loader_schemas.yaml is reported; the file is left alone."""
    import yaml

    files = {"load_a_2026.parquet": ["a", "added"], "load_b_2026.parquet": ["a"]}
    dest = _fake_releases(monkeypatch, tmp_path, files, ["load_a", "load_b"])
    committed = yaml.safe_dump({fn: [{"name": "a", "type": "Int64"}] for fn in ("load_a", "load_b")})
    dest.write_text(committed, encoding="utf-8")

    assert generate.audit_loader_columns() == 1
    said = capsys.readouterr()
    assert "load_a: 1 unlisted: added" in said.err and "load_b" not in said.err
    assert "1 unlisted in 1 of 2 loaders" in said.out
    assert dest.read_text(encoding="utf-8") == committed

    files["load_a_2026.parquet"].remove("added")
    assert generate.audit_loader_columns() == 0
    generate.loader_schemas.cache_clear()  # the audit read the tmp file


def test_loader_schema_refresh_failed_read_is_not_an_absent_season(tmp_path, monkeypatch):
    """A-L11: a 403 / 5xx / dead connection on a footer is unknown, not absent.

    The loader keeps its committed schema (it is neither rebuilt from an older season nor
    dropped from the file) and the run exits 1 naming the failure; a 404 season is still skipped.
    """
    import polars as pl
    import yaml

    from tools.codegen import spec

    def fake_schema(url):
        name = url.rsplit("/", 1)[-1]
        if name == "flaky_2026.parquet":
            raise FileNotFoundError(url)  # not published yet
        if name == "flaky_2025.parquet":
            raise PermissionError(f"403 Forbidden {url}")
        return {"a": pl.Int64, "older_only": pl.Int64}

    rel = spec.ReleasesConfig(
        bases={"b": "https://example.invalid/"},
        loaders=[spec.Loader(fn="load_flaky", league="cfb", base="b", url="flaky_{season}.parquet", tag="t")],
    )
    committed = {"load_flaky": [{"name": "a", "type": "Int64"}, {"name": "b", "type": "String"}]}
    (tmp_path / "schemas").mkdir()
    (tmp_path / "schemas" / "loader_schemas.yaml").write_text(yaml.safe_dump(committed), encoding="utf-8")
    monkeypatch.setattr(generate, "ENDPOINTS", tmp_path / "endpoints")
    monkeypatch.setattr(generate.spec, "load_releases", lambda path: rel)
    monkeypatch.setattr(generate, "_remote_parquet_schema", fake_schema)
    generate.loader_schemas.cache_clear()  # read the tmp file, not the warm repo one

    assert generate.refresh_loader_schemas() == 1

    written = yaml.safe_load((tmp_path / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))
    assert written == committed


@skip_if_no_live
def test_remote_parquet_schema_reads_a_github_release_footer():
    """GitHub's release CDN answers a suffix range with 501, which polars 2.0's own
    HTTP reader sends for the footer -- so a bare ``pl.read_parquet_schema(url)`` raises."""
    url = (
        "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
        "espn_cfb_passing/cfb_passing_2025.parquet"
    )
    assert "player_id" in generate._remote_parquet_schema(url)


def test_loader_notes_reach_the_docstring_and_the_page():
    """A `notes:` caveat must render in BOTH generated surfaces.

    A coverage caveat is only useful where someone reads it. The docstring
    serves help() and IDEs; the reference page serves the docs site. Wiring one
    and not the other is the failure this guards -- the caveat looks documented
    while the audience that would act on it never sees it.
    """
    from tools.codegen import spec

    ld = spec.Loader(
        fn="load_demo_thing",
        league="mlb",
        base="sdv",
        url="demo/demo_{season}.parquet",
        tag="demo",
        min_season=1988,
        notes="``demo_field`` is absent before 2008 and only 45.7% populated in 2007.",
    )

    doc = generate._build_loader_docstring(ld)
    assert "Note:" in doc
    assert "45.7% populated in 2007" in doc
    # Note must precede Raises/Example so it is visible without scrolling.
    assert doc.index("Note:") < doc.index("Raises:")

    template = generate.render.ENV.get_template("loaders_page.md.jinja")
    page = template.render(
        prefix="mlb",
        sidebar_position=1,
        loaders=[
            {
                "fn": ld.fn,
                "notes": ld.notes,
                "tag": ld.tag,
                "tag_url": "",
                "url": "",
                "automation": {"repo": "", "workflow": ""},
                "return_table": "",
                "example_seasons": 2024,
            }
        ],
    )
    assert ":::caution[Coverage]" in page
    assert "45.7% populated in 2007" in page


def test_loader_without_notes_emits_no_empty_caveat_block():
    """No `notes:` must mean no Note section and no empty admonition."""
    from tools.codegen import spec

    ld = spec.Loader(
        fn="load_demo_plain",
        league="mlb",
        base="sdv",
        url="demo/demo_{season}.parquet",
        tag="demo",
    )
    assert "Note:" not in generate._build_loader_docstring(ld)

    template = generate.render.ENV.get_template("loaders_page.md.jinja")
    page = template.render(
        prefix="mlb",
        sidebar_position=1,
        loaders=[
            {
                "fn": ld.fn,
                "notes": "",
                "tag": ld.tag,
                "tag_url": "",
                "url": "",
                "automation": {"repo": "", "workflow": ""},
                "return_table": "",
                "example_seasons": 2024,
            }
        ],
    )
    assert ":::caution" not in page


def test_loader_see_also_renders_after_the_example():
    """A manifest `see_also` becomes the docstring's See Also block; none means no block."""
    from tools.codegen import spec

    kw = dict(fn="load_demo_shots", league="nba", base="sdv", url="demo/demo_{season}.parquet", tag="demo")
    link = {"name": "sdvplot", "note": "draws the court", "url": "https://sdvplot.sportsdataverse.org/"}
    doc = generate._build_loader_docstring(spec.Loader(**kw, see_also=[link]))
    assert doc.index("Example:") < doc.index("See Also:")
    assert "* `sdvplot`_ - draws the court" in doc
    assert ".. _sdvplot: https://sdvplot.sportsdataverse.org/" in doc
    assert "See Also:" not in generate._build_loader_docstring(spec.Loader(**kw))


def _failing_import(exc):
    def fake(name, *a, **k):
        raise exc

    return fake


def test_league_import_failure_raises_unless_the_package_is_absent(monkeypatch):
    """A-L11: only a league package that does not exist yet reads as "no names"; any other failure raises.

    An empty answer on a mid-edit syntax error or a missing optional dependency would silently change
    the generated public names (``reserved_names``) or drop every documented parameter
    (``_docstring_param_descs``) on a local regen.
    """
    import pytest

    absent = ModuleNotFoundError("No module named 'sportsdataverse.nba'", name="sportsdataverse.nba")
    monkeypatch.setattr(importlib, "import_module", _failing_import(absent))
    assert generate._import_league_package("nba") is None
    assert generate.reserved_names("nba") == set()
    for exc in (
        SyntaxError("invalid syntax"),
        ModuleNotFoundError("No module named 'curl_cffi'", name="curl_cffi"),
        ModuleNotFoundError("No module named 'sportsdataverse.nba.nba_stats'", name="sportsdataverse.nba.nba_stats"),
    ):
        monkeypatch.setattr(importlib, "import_module", _failing_import(exc))
        with pytest.raises(type(exc)):
            generate.reserved_names("nba")
        with pytest.raises(type(exc)):
            generate._docstring_param_descs.__wrapped__("nba", "nba_stats_leaguedashplayerstats")


def test_native_schema_parser_crash_is_a_failure_not_a_skip():
    """A-N14: a parser that cannot read its committed capture is reported (``--schemas`` exits 1), never skipped."""
    written, failed = generate._write_native_schemas({"mlb_api": {"no_such_capture.json": "team_roster"}})
    assert written == 0
    assert len(failed) == 1 and failed[0].startswith("mlb_api/team_roster (no_such_capture.json): FileNotFoundError")


def test_pl_to_doc_type_reads_pandas_dtypes() -> None:
    """Pandas spellings map like their polars twins."""
    import pandas as pd

    frame = pd.DataFrame(
        {
            "ts": pd.to_datetime(["2026-01-01"]).tz_localize("UTC"),
            "i": pd.array([1], dtype="Int64"),
            "f": pd.array([1.5], dtype="Float64"),
            "b": pd.array([True], dtype="boolean"),
            "c": pd.Categorical(["a"]),
            "o": ["a"],
        }
    )
    got = {n: generate._pl_to_doc_type(str(t)) for n, t in frame.dtypes.items()}
    assert got == {"ts": "datetime", "i": "integer", "f": "double", "b": "logical", "c": "character", "o": "character"}


def test_pl_to_doc_type_keeps_dates_and_lists() -> None:
    """Dates, datetimes, lists and structs keep their own doc types; only scalars fold by family."""
    import polars as pl

    got = {
        str(t): generate._pl_to_doc_type(str(t))
        for t in (
            pl.Date,
            pl.Datetime("us", "UTC"),
            pl.List(pl.Int64),
            pl.List(pl.Utf8),
            pl.Array(pl.Int64, 2),
            pl.Int32,
            pl.UInt32,
            pl.Float64,
            pl.Boolean,
            pl.Utf8,
            pl.Struct({"points": pl.Utf8}),
            pl.Decimal(10, 2),
        )
    }
    assert list(got.values()) == [
        "date",
        "datetime",
        "list",
        "list",
        "list",
        "integer",
        "integer",
        "double",
        "logical",
        "character",
        "struct",
        "double",
    ]


def test_metadata_file_distinguishes_empty_documents_and_invalid_roots(tmp_path):
    path = tmp_path / "schema.yaml"
    path.write_text("", encoding="utf-8")
    assert generate._yaml_file(path) == {}
    for raw in ('""', "[]", "false", "0"):
        path.write_text(raw, encoding="utf-8")
        with pytest.raises(ValueError, match=r"schema.yaml: expected a mapping"):
            generate._yaml_file(path)


def test_loader_rejects_corrupt_metadata_with_column_context():
    name, columns = next((k, v) for k, v in generate.loader_schemas().items() if v)
    column = columns[0]
    for dtype, error in ((None, SystemExit), ([], ValueError)):
        with pytest.raises(error) as caught:
            generate._assert_declared_types_are_strings({name: [dict(column, type=dtype)]})
        assert f"{name}.{column['name']}" in str(caught.value)


def test_example_options_must_be_keyword_mappings(monkeypatch):
    scope, examples = next((k, v) for k, v in generate._autodoc_example_args().items() if v)
    name = next(iter(examples))
    monkeypatch.setattr(generate, "_yaml_file", lambda path: {scope: {name: []}})
    with pytest.raises(ValueError, match="expected a mapping") as caught:
        generate._autodoc_example_args.__wrapped__()
    assert f"{scope}.{name}" in str(caught.value)
