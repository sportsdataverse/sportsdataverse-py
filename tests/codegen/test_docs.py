"""Offline tests for the generated documentation layer (``generate.render_*``).

These cover the pure markdown renderers -- the 8-section reference block, the league
index, the loaders page, and the parameter reference -- without touching the network.
``generate.py --docs`` writes the per-league reference subtree into the live Docusaurus
tree (``docs/docs/{league}/``); a drift guard asserts that tree matches a fresh render.
"""

from __future__ import annotations

import re

import pytest

from tools.codegen import generate

# ===========================================================================
# Reference block -- the 8-section per-function page (Task 1 contract)
# ===========================================================================


def test_reference_block_has_all_sections():
    md = generate.render_reference_page("nba", "espn_site_v2")
    assert "## espn_nba_scoreboard\n" in md
    assert "Endpoint URL" in md
    assert "Valid URL" in md
    # nba_api-style parameter table (6-column: added Description column in F2a)
    assert "| API Parameter | Python | Pattern | Required | Nullable | Description |" in md
    assert "### Returns" in md
    assert "### Example" in md
    assert "Last validated" not in md  # A-L4: the never-set field and its line are gone
    assert "```python" in md  # runnable example fence


def test_reference_block_renders_frames_schema_as_multiple_tables():
    """The ESPN summary endpoint uses a ``kind: frames`` schema; each sub-frame
    should render as its own bolded ``@return`` table."""
    md = generate.render_reference_page("nba", "espn_site_v2")
    assert "## espn_nba_summary\n" in md
    assert "**boxscore_player**" in md  # a named sub-frame from summary.yaml


def test_reference_page_documents_resolved_wrapper_names():
    """Flat-API pages must show the SAME names the module codegen emits -- e.g. the
    api-web pbp wrapper is version-qualified to ``nhl_web_pbp`` (collision with the
    ``nhl_pbp`` composite), and a clean name like ``nhl_boxscore`` stays bare."""
    md = generate.render_reference_page("nhl", "nhl_api_web")
    assert "## nhl_web_pbp\n" in md
    assert "## nhl_boxscore\n" in md


# ===========================================================================
# Index / loaders / parameters pages (Task 2 contract)
# ===========================================================================


def test_league_index_lists_api_rows_and_loaders():
    """Each API and the loaders page are reached from their provider's own section (0.1.5 layout)."""
    md = generate.render_league_index(
        "nba",
        source_rows=generate._league_source_rows("nba", autodoc_names=[]),
        category_rows=[],
    )
    assert "# NBA (`sportsdataverse.nba`)" in md
    assert "## Data sources" in md
    assert "[ESPN site API (v2)](reference/site)" in md
    assert "[sportsdataverse-data releases](reference/loaders)" in md


# --- Highlights: curated functions pulled out of the Additional bucket ------


def test_highlighted_names_intersects_against_the_real_autodoc_set():
    # A curated name that doesn't actually exist in this call's autodoc set (typo,
    # or since moved to a generated page) is silently dropped, not surfaced.
    highlighted = generate._highlighted_names("mbb", ["espn_mbb_schedule", "not_a_real_function"])
    assert highlighted == {"espn_mbb_schedule"}


def test_highlighted_names_is_always_empty_for_the_global_scope():
    assert generate._highlighted_names(None, ["espn_mbb_schedule"]) == set()


def test_autodoc_family_checks_highlighted_before_the_registry():
    # espn_mbb_schedule resolves to the ESPN provider through sources.yaml (0.1.5 replaced the
    # name-token families); a curated "start here" pick is still pulled out into Highlights.
    mod = "sportsdataverse.mbb.mbb_schedule"
    assert generate._autodoc_family("espn_mbb_schedule", module=mod) == "ESPN"
    assert generate._autodoc_family("espn_mbb_schedule", frozenset({"espn_mbb_schedule"}), module=mod) == "Highlights"


def test_render_league_index_highlights_row_and_additional_count_do_not_overlap():
    md = generate.render_league_index(
        "mbb",
        has_additional=True,
        additional_count=317,
        has_highlights=True,
        highlights_count=9,
        source_rows=generate._league_source_rows("mbb", autodoc_names=[]),
        category_rows=[],
    )
    assert '| [Highlights](reference/additional#highlights) | curated "start here" functions | 9 |' in md
    assert "| [Additional functions](reference/additional) | hand-written wrappers & helpers | 317 |" in md


def test_render_league_index_omits_highlights_row_by_default():
    md = generate.render_league_index("nba")
    assert "Highlights" not in md


def test_mbb_additional_page_has_a_highlights_group_first():
    names = generate._autodoc_names("mbb", "")
    groups = generate._autodoc_groups("mbb", names)
    assert groups[0]["family"] == "Highlights"
    highlighted_fns = {fn["name"] for fn in groups[0]["functions"]}
    assert "espn_mbb_pbp" in highlighted_fns
    assert "espn_mbb_schedule" in highlighted_fns


def test_loaders_page_states_the_pipeline_and_has_per_loader_blocks():
    md = generate.render_loaders_page("nhl")
    # the docs site has no Mermaid theme, so a fence is published as raw `flowchart` source
    assert "```mermaid" not in md
    assert "scrape / raw → enrich → release asset → `load_*()`" in md
    assert "## Automation status" in md
    assert "## load_nhl_pbp\n" in md
    # a 404-safe loader example call
    assert "load_nhl_pbp(seasons=" in md


def test_reference_headings_are_plain_names_with_unique_sub_heading_ids():
    md = generate.render_reference_page("nba", "espn_site_v2")
    assert "## `" not in md
    assert "toc_max_heading_level: 2\n" in md
    assert "### Returns {#espn_nba_scoreboard-returns}" in md
    assert "### Example {#espn_nba_scoreboard-example}" in md
    ids = re.findall(r"\{#([\w-]+)\}", md)
    assert len(ids) == len(set(ids)) > 0


def test_loaders_page_uses_the_bracketed_admonition_title():
    md = generate.render_loaders_page("cfb")
    assert ":::caution[Coverage]" in md
    assert ":::caution Coverage" not in md
    assert "### Returns {#load_cfb_pbp-returns}" in md
    assert "toc_max_heading_level: 2\n" in md


def test_autodoc_heading_is_the_plain_name_and_the_signature_follows():
    md = generate.render_autodoc_page("mbb", "")
    assert "### `" not in md
    assert "### espn_mbb_pbp {#espn_mbb_pbp}\n\n`espn_mbb_pbp(" in md


def test_autodoc_page_names_a_nested_home_by_its_full_path(monkeypatch):
    # A home nested two levels down must name its real import path, not ``sportsdataverse.<prefix>``.
    monkeypatch.setattr(generate, "_home_module", lambda p: f"sportsdataverse.basketball.ncaa.{p}")
    md = generate.render_autodoc_page("mbb", "")
    assert "`sportsdataverse.basketball.ncaa.mbb`" in md


def test_container_groups_list_a_two_level_home_by_its_direct_child(monkeypatch):
    monkeypatch.setattr(generate, "_NESTED_HOMES", {"sihf": "hockey.sihf", "zzz": "hockey.swiss.zzz"})
    hockey = generate._container_groups({})["hockey"]
    assert "sihf" in hockey and "swiss" in hockey
    assert "zzz" not in hockey


def test_parameters_page_escapes_union_types():
    md = generate.render_parameters_page()
    assert "| Python | API | Type | Default | Pattern | Nullable |" in md
    # ``int|str`` must be pipe-escaped so it doesn't break the markdown table
    assert "int\\|str" in md
    assert "| int|str |" not in md


def test_category_json_is_valid_json():
    import json

    out = json.loads(generate.render_category("Reference", 1, True))
    assert out == {"label": "Reference", "position": 1, "collapsed": True}


# ===========================================================================
# Staging drift guard -- the committed tree must match a fresh render
# ===========================================================================


@pytest.mark.xdist_group("codegen_render")
def test_generated_docs_tree_is_current(first_render):
    # Compare against the session render rather than a fourth identical one.
    stale = generate._docs_stale(rendered=first_render(generate._render_docs_all))
    assert stale == [], f"stale generated docs (run `python tools/codegen/generate.py --docs`): {stale}"


def test_render_league_index_see_also_comes_from_companions_yaml():
    """soccer has companion entries; a league without any renders no ``## See also``."""
    soccer = generate.render_league_index("soccer")
    assert "## See also" in soccer
    assert "[kloppy](https://kloppy.pysport.org)" in soccer
    # The block sits between the reference table and the Examples section.
    assert soccer.index("## See also") < soccer.index("## Examples")
    assert "## See also" not in generate.render_league_index("mls")  # no companions.yaml key


def test_companions_yaml_entries_are_well_formed():
    for prefix, entries in generate._companions_map().items():
        assert entries, prefix
        for entry in entries:
            assert set(entry) == {"name", "url", "note"}, (prefix, entry)
            assert entry["url"].startswith("https://"), (prefix, entry["url"])


def test_companion_notes_do_not_shadow_autodoc_names():
    """A bare function name in a companion note reads as "already documented" to the
    autodoc corpus scan (``_is_documented``) and silently drops that function from its
    helpers page, so check every in-scope name against the notes with the generator's
    own predicate -- not against the autodoc survivors, which would no longer list it."""
    notes = " ".join(e["note"] for entries in generate._companions_map().values() for e in entries)
    per_league, global_names = generate._coverage_scope_names()
    in_scope = set(global_names).union(*per_league.values())
    shadowed = sorted(n for n in in_scope if generate._is_documented(n, notes))
    assert shadowed == [], shadowed


def test_flat_reference_page_heads_with_the_family_notes():
    # A family's docstring notes (license, owner rulings, sanctions flags) must reach the docs
    # site: the per-function reference blocks have no Notes section of their own.
    from tools.codegen import generate as _gen

    page = _gen.render_reference_page("khl", "khl_rest")
    head = page.split("\n## ", 1)[0]
    assert "> **Note:**" in head
    assert "> **Note:**" not in _gen.render_reference_page("nhl", "nhl_api_web").split("\n## ", 1)[0]


def test_a_dict_of_frames_autodoc_function_renders_one_table_per_frame():
    """B-M32: the live boxscore returns six frames; its Returns section is six tables, not one flat
    table of ``game.game_id``-style names."""
    groups = generate._autodoc_groups("nba", ["nba_live_boxscore"])
    fn = groups[0]["functions"][0]
    assert [f["section"] for f in fn["return_frames"]] == [
        "game",
        "officials",
        "home_players",
        "away_players",
        "home_team",
        "away_team",
    ]
    assert fn["return_columns"] == [] and fn["return_unverified"] == ""
    assert not any("." in c["name"] for f in fn["return_frames"] for c in f["columns"])


def test_the_espn_reference_pages_document_only_the_wrappers_their_names_run():
    """B-M31: in seven leagues a hand-written ``espn_<lg>_calendar`` (and wbb/wnba standings, roster,
    draft) holds the package-level name, so the generated wrapper's block documented a signature and
    table that name never runs. The reference pages document a view only when the package name
    resolves to the generated ``*_espn_ext`` wrapper; the autodoc page takes the hand-written one."""
    import importlib

    cfg = generate.spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
    params = generate.spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
    apis = [generate.spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", params) for a in generate.ESPN_APIS]
    wrong = []
    for lg in cfg.leagues:
        pkg = importlib.import_module(f"sportsdataverse.{generate._league_module(lg.prefix)}")
        for v in generate._documented_espn_views(lg, apis, cfg.hosts):
            if not getattr(getattr(pkg, v.fn_name, None), "__module__", "").endswith("_espn_ext"):
                wrong.append(v.fn_name)
    assert wrong == []
    cfb = next(lg for lg in cfg.leagues if lg.prefix == "cfb")
    names = {v.fn_name for v in generate._espn_league_views(cfb, apis, cfg.hosts)}
    assert "espn_cfb_calendar_site" in names and "espn_cfb_calendar" not in names  # 3.9 PR4 rename
    assert "## espn_cfb_calendar" not in generate.render_reference_page("cfb", "espn_site_v2").splitlines()


def test_a_shadowed_espn_view_is_kept_off_the_reference_page(monkeypatch):
    """R903-1: after the 3.9 PR4 rename nothing is shadowed, so ``_documented_espn_views``' filter is a
    backstop. Undo the calendar rename and the shadowed generated ``espn_cfb_calendar`` must still stay
    off the site page, which documents only what the package name runs."""
    monkeypatch.delitem(generate._ESPN_COLLISION_VERSIONED, "calendar")
    cfg = generate.spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
    params = generate.spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
    apis = [generate.spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", params) for a in generate.ESPN_APIS]
    cfb = next(lg for lg in cfg.leagues if lg.prefix == "cfb")
    assert "espn_cfb_calendar" in {v.fn_name for v in generate._espn_league_views(cfb, apis, cfg.hosts)}
    lines = generate.render_reference_page("cfb", "espn_site_v2").splitlines()
    assert "## espn_cfb_calendar" not in lines and "## espn_cfb_scoreboard" in lines


def test_atrium_end_year_is_documented_not_allowlisted():
    """R901-2: ``atrium_end_year`` is user-facing (every atrium wrapper tells callers to use it), so its
    parser module is exempt from the ``_parsers`` leak rule and it gets an autodoc reference block."""
    assert "atrium_end_year" in generate._autodoc_names("atrium", "")
    assert "atrium_end_year" not in generate._coverage_allowlist().get("atrium", set())
    assert generate._is_documented("atrium_end_year", generate._docs_corpus("atrium"))


def test_doc_view_lists_the_docstring_raises():
    def f(x):
        """Do it.

        Args:
            x: a value.

        Raises:
            ValueError: a bad | value,
                wrapped.
            NoDataError: nothing there.
        """

    assert generate._doc_view(f)["raises"] == [
        {"exc": "ValueError", "description": "A bad | value, wrapped."},  # each row starts with a capital
        {"exc": "NoDataError", "description": "Nothing there."},
    ]


def _autodoc_fn(**over):
    fn = {
        "name": "f",
        "signature": "()",
        "short": "Do it.",
        "long": "",
        "params": [],
        "returns": "A frame.",
        "return_columns": [],
        "return_frames": [],
        "return_unverified": "",
        "raises": [{"exc": "ValueError", "description": "bad."}],
        "example": "",
        "methods": [],
    }
    return {**fn, **over}


def test_autodoc_page_renders_raises_after_returns():
    from tools.codegen import render

    md = render.ENV.get_template("autodoc_page.md.jinja").render(
        title="T", module="m", sidebar_position=50, groups=[{"family": "F", "functions": [_autodoc_fn()]}], minted=False
    )
    assert "**Raises**\n\n| Exception | Description |\n|---|---|\n| `ValueError` | bad. |\n" in md
    assert md.index("**Returns**") < md.index("**Raises**")
    bare = render.ENV.get_template("autodoc_page.md.jinja").render(
        title="T",
        module="m",
        sidebar_position=50,
        groups=[{"family": "F", "functions": [_autodoc_fn(raises=[])]}],
        minted=False,
    )
    assert "**Raises**" not in bare


def test_autodoc_intro_names_minted_functions_only_where_there_are_some():
    from tools.codegen import render

    def page(minted):
        return render.ENV.get_template("autodoc_page.md.jinja").render(
            title="T", module="m", sidebar_position=50, groups=[], minted=minted
        )

    assert "Hand-written wrappers, loaders, and helpers in `m` that are not\ngenerated" in page(False)
    assert "above" not in page(False) and "above" not in page(True)  # a standalone page: nothing is above it
    assert "Hand-written wrappers" not in page(True)
    assert "per-competition functions minted from the competition registry" in page(True)
    assert "Hand-written wrappers, loaders, and helpers in `" in generate.render_autodoc_page("mbb", "")


@pytest.mark.xdist_group("codegen_render")
def test_changed_league_render_matches_complete_reference(first_render, tmp_path, monkeypatch):
    from tools.hooks import check_changed_docs as preview

    source = "sportsdataverse/nba/nba_play_context.py"
    page = "nba/reference/additional/analytics.md"
    full = first_render(generate._render_docs_all)
    scopes = preview.changed_leagues([source, "docs/docs/" + page], generate._doc_leagues())
    assert scopes == {"nba"}
    subset = preview.render_scopes(scopes, generate._doc_leagues())
    assert page in subset
    assert subset == {key: text for key, text in full.items() if key.startswith("nba/")}

    # Recreate the exact one-page wording drift that escaped the local checks.
    for rel, text in subset.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(text.encode())
    (tmp_path / page).write_bytes(
        subset[page].replace("per matched field-goal attempt", "per field-goal attempt").encode()
    )
    monkeypatch.setattr(generate, "DOCS", tmp_path)
    monkeypatch.setattr(preview, "render_scopes", lambda *_: subset)
    assert preview.check([source]) == [page]


def test_changed_docs_cover_all_cross_league_callable_exports(monkeypatch):
    from tools.hooks import check_changed_docs as preview

    leagues = generate._doc_leagues()
    homes = {tuple(generate._league_module(name).split(".")): name for name in leagues}
    consumers = preview._doc_consumers(homes)
    monkeypatch.setattr(preview, "_doc_consumers", lambda _: consumers)
    import importlib

    covered, _ = generate._coverage_scope_names()
    for league, names in covered.items():
        home = f"sportsdataverse.{generate._league_module(league)}"
        module = importlib.import_module(home)
        origins = {getattr(module, name).__module__ for name in names}
        for origin in origins:
            if origin == home or origin.startswith(home + "."):
                continue
            path = origin.replace(".", "/") + ".py"
            scopes = preview.changed_leagues([path], leagues)
            assert scopes is None or league in scopes, (path, league, scopes)
    paths = ["sportsdataverse/nba/nba_shot_value.py", "sportsdataverse/mbb/mbb_ncaa_events.py"]
    assert preview.changed_leagues(paths, leagues) == {"nba", "wnba", "mbb", "wbb"}


def test_changed_docs_fall_back_to_full_for_shared_inputs(monkeypatch):
    from tools.hooks import check_changed_docs as preview

    for module in ("mbb_ratings", "mbb_rapm"):
        path = f"sportsdataverse/mbb/{module}.py"
        assert preview.changed_leagues([path], generate._doc_leagues()) == {"mbb", "wbb"}
        assert preview.changed_leagues([path], ["mbb"]) == {"mbb"}
    marker = ["nba/reference/additional/analytics.md"]
    monkeypatch.setattr(generate, "_docs_stale", lambda: marker)
    for shared in ("tools/codegen/templates/autodoc_page.md.jinja", "sportsdataverse/__init__.py"):
        assert preview.check(["sportsdataverse/nba/nba_play_context.py", shared]) == marker

    assert preview.check(["sportsdataverse/nba/__init__.py"]) == marker

    # A mixed push still gets a fast diagnosis for known leagues.
    source = r"sportsdataverse\nba\nba_play_context.py"
    observed = []
    leagues = generate._doc_leagues()
    resolve = generate._league_module
    monkeypatch.setattr(generate, "_league_module", lambda name: observed.append(name) or resolve(name))
    monkeypatch.setattr(preview, "render_scopes", lambda scopes, _: {marker[0]: "stale"} if scopes == {"nba"} else {})
    assert preview.main(["--before-full", shared]) == 0
    observed.clear()
    assert preview.main(["--before-full", shared, *([source] * 100)]) == 1
    assert observed == leagues


def test_loader_only_leagues_do_not_require_a_module(monkeypatch):
    from tools.hooks import check_changed_docs as preview

    monkeypatch.setattr(generate, "_COVERAGE_LEAGUES", ["nba"])
    homes = {("nba",): "nba", ("loaders_only",): "loaders_only"}
    consumers = preview._doc_consumers(homes)
    assert consumers["sportsdataverse.nba.nba_shot_value"] == {"nba"}


def test_removed_source_needs_full_render(tmp_path, monkeypatch):
    from tools.hooks import check_changed_docs as preview

    monkeypatch.setattr(generate, "ROOT", tmp_path)
    monkeypatch.setattr(generate, "_doc_leagues", lambda: ["nba", "wnba"])
    marker = ["wnba/reference/additional/analytics.md"]
    monkeypatch.setattr(generate, "_docs_stale", lambda: marker)
    assert preview.check(["sportsdataverse/nba/nba_shot_value.py"]) == marker


def test_preview_maps_nested_package_and_changed_reference_pages(tmp_path, monkeypatch):
    from tools.hooks import check_changed_docs as preview

    assert preview.changed_leagues(["sportsdataverse/hockey/ahl/ahl_pbp.py"], ["ahl"]) == {"ahl"}
    pages = {
        "cfb/reference/additional/models-and-calculators-3.md": "Totals use home pace",
        "mbb/reference/additional/stats-ncaa-org-5.md": "Weighted sparse joint",
    }
    monkeypatch.setattr(generate, "DOCS", tmp_path)
    monkeypatch.setattr(
        preview, "render_scopes", lambda scopes, leagues: {k: v for k, v in pages.items() if k.split("/")[0] in scopes}
    )
    paths = ["sportsdataverse/cfb/cfb_game_predict.py", "sportsdataverse/mbb/mbb_ncaa_rapm_league.py"]
    assert preview.check(paths) == list(pages)
    for rel, text in pages.items():
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_bytes(text.encode())
    assert preview.check(paths) == []
    orphan = "mbb/reference/additional/old.md"
    (tmp_path / orphan).touch()
    assert preview.check(paths) == [orphan + " (orphan)"]
    pages["cfb/reference/new.md"] = "new export"
    assert preview.check(paths[:1]) == ["cfb/reference/new.md"]


def test_preview_since_uses_repo_root_and_shared_changelog(monkeypatch):
    from tools.hooks import check_changed_docs as preview

    def git(args, **kwargs):
        assert kwargs["cwd"] == generate.ROOT
        if args[1] == "merge-base":
            return "abc123\n"
        assert "CHANGELOG.md" in args and "tools/hooks/sync_docs_changelog.py" in args
        if args[1] == "ls-files":
            assert "--exclude-standard" in args
            return b""
        assert "abc123" in args
        return b"CHANGELOG.md\0"

    monkeypatch.setattr(preview.subprocess, "check_output", git)
    monkeypatch.setattr(generate, "_docs_stale", lambda: ["changelog.md"])
    assert preview.main(["--since", "origin/main"]) == 1


def test_preview_since_includes_an_untracked_orphan(tmp_path, monkeypatch):
    import subprocess

    from tools.hooks import check_changed_docs as preview

    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY"):
        monkeypatch.delenv(key, raising=False)

    def git(*args):
        subprocess.run(["git", *args], cwd=tmp_path, check=True)

    git("init", "-q")
    git(
        "-c",
        "user.name=test",
        "-c",
        "user.email=test@example.invalid",
        "-c",
        "core.hooksPath=disabled-hooks",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "--allow-empty",
        "-q",
        "-m",
        "base",
    )
    docs = tmp_path / "docs/docs"
    orphan = docs / "nba/orphan.md"
    orphan.parent.mkdir(parents=True)
    monkeypatch.setattr(generate, "ROOT", tmp_path)
    monkeypatch.setattr(generate, "DOCS", docs)
    monkeypatch.setattr(generate, "_doc_leagues", lambda: ["nba"])
    monkeypatch.setattr(preview, "render_scopes", lambda *_: {})
    assert preview.main(["--since", "HEAD"]) == 0
    orphan.write_bytes(b"orphan")
    assert preview.main(["--since", "HEAD"]) == 1
    git("add", "docs")
    assert preview.main(["--since", "HEAD"]) == 1


def test_preview_since_notices_removed_and_rebound_cross_league_exports(tmp_path, monkeypatch):
    """Use the real WNBA aliases added in 6ca655a9810, even when today's inventory has lost one."""
    import subprocess

    from tools.hooks import check_changed_docs as preview

    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY"):
        monkeypatch.delenv(key, raising=False)
    path = "sportsdataverse/wnba/wnba_shot_value.py"
    original = (generate.ROOT / path).read_bytes()
    alias = b"from sportsdataverse.nba.nba_shot_value import make_prob_joint as make_prob_joint"
    assert original.count(alias) == 1
    target = tmp_path / path
    target.parent.mkdir(parents=True)
    target.write_bytes(original)
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "add", path], cwd=tmp_path, check=True)
    base = subprocess.check_output(["git", "write-tree"], cwd=tmp_path, text=True).strip()
    monkeypatch.setattr(generate, "ROOT", tmp_path)
    target.write_bytes(original + b"\n# documentation only\n")
    assert not preview._lost_binding(base, path)
    assert not preview._lost_binding(base, path.replace("/", "\\"))
    monkeypatch.setattr(generate, "_docs_stale", lambda: ["wnba/reference.md"])
    for replacement in (b"", alias.replace(b"joint as", b"by_context as")):
        target.write_bytes(original.replace(alias, replacement))
        assert preview.check([path], base=base) == ["wnba/reference.md"]
    # Model the same archive as HEAD without creating a commit in the test repository.
    lost = preview._lost_binding
    monkeypatch.setattr(preview, "_lost_binding", lambda ref, file: ref == "HEAD" and lost(base, file))
    assert preview.main([path]) == 1


@pytest.mark.xdist_group("codegen_render")
def test_changed_shot_adapter_matches_both_full_league_renders(first_render):
    """The NBA implementation also supplies public WNBA shot-value methods."""
    from tools.hooks import check_changed_docs as preview

    leagues = generate._doc_leagues()
    scopes = preview.changed_leagues([r"sportsdataverse\nba\nba_shot_value.py"], leagues)
    assert scopes == {"nba", "wnba"}
    selected = preview.render_scopes(scopes, leagues)
    full = first_render(generate._render_docs_all)
    assert selected == {name: page for name, page in full.items() if name.startswith(("nba/", "wnba/"))}


def test_plain_import_removal_changes_the_doc_binding_inventory():
    from tools.hooks.check_changed_docs import _export_bindings

    source = (generate.ROOT / "sportsdataverse/wnba/wnba_current_impact.py").read_bytes()
    before = _export_bindings(source)
    after = _export_bindings(source.replace(b"import pandas as pd", b""))
    assert before - after == {("pd", "pandas")}
