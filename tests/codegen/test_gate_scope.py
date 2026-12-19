"""The ``--check`` gates see every input they are meant to (audit findings A-32, A-34, A-35, A-36)."""

from __future__ import annotations

import pkgutil

from tools.codegen import generate


def test_every_public_subpackage_is_scoped_or_exempt():
    assert generate._unscoped_subpackages() == []


def test_a_subpackage_neither_scoped_nor_exempt_fails(monkeypatch):
    """A-32: ``sportsdataverse.wexp`` sat outside the coverage, sources and returns gates unnoticed."""
    exempt = dict(generate._COVERAGE_EXEMPT_SUBPACKAGES)
    exempt.pop("analytics")
    monkeypatch.setattr(generate, "_COVERAGE_EXEMPT_SUBPACKAGES", exempt)
    assert generate._unscoped_subpackages() == ["analytics"]


def test_wexp_is_scoped():
    """The A-32 case: once documented, ``wexp`` is a gated scope, not an exemption."""
    assert "wexp" in generate._COVERAGE_LEAGUES and "wexp" not in generate._COVERAGE_EXEMPT_SUBPACKAGES


def test_every_exemption_is_a_live_unscoped_subpackage_with_a_reason():
    import sportsdataverse

    subpackages = {m.name for m in pkgutil.iter_modules(sportsdataverse.__path__) if m.ispkg}
    scoped = {generate._league_module(lg).split(".")[0] for lg in generate._COVERAGE_LEAGUES}
    for name, why in generate._COVERAGE_EXEMPT_SUBPACKAGES.items():
        assert name in subpackages and name not in scoped and why.strip(), name


def test_the_leak_gate_scans_the_changelog_pages_and_fragments(tmp_path, monkeypatch):
    """A-34: fragments fold into ``docs/src/pages/CHANGELOG.md``, which the site publishes."""
    (tmp_path / "docs" / "docs").mkdir(parents=True)
    (tmp_path / "docs" / "src" / "pages").mkdir(parents=True)
    (tmp_path / "changelog.d").mkdir()
    # Spelled in pieces so this file does not trip the repo's own private-reference guards.
    (tmp_path / "docs" / "src" / "pages" / "CHANGELOG.md").write_text("see " + "Claude" + "Cowork\n", encoding="utf-8")
    (tmp_path / "changelog.d" / "x.fixed.md").write_text("- read " + "C:" + "\\Users\\me\\x\n", encoding="utf-8")
    monkeypatch.setattr(generate, "ROOT", tmp_path)
    monkeypatch.setattr(generate, "DOCS", tmp_path / "docs" / "docs")
    hits = generate._internal_leaks()
    assert [h.split(":")[0] for h in hits] == ["changelog.d/x.fixed.md", "docs/src/pages/CHANGELOG.md"], hits


def test_docs_stale_flags_a_top_level_dir_nothing_owns(tmp_path, monkeypatch):
    """A-35: a league dropped from ``leagues.yaml`` left its ``docs/docs/<league>`` served and unflagged."""
    for d in ("nba", "architecture", "dropped_league"):
        (tmp_path / d).mkdir()
        (tmp_path / d / "index.md").write_text("x\n", encoding="utf-8", newline="\n")
    monkeypatch.setattr(generate, "DOCS", tmp_path)
    monkeypatch.setattr(generate, "_generated_docs_roots", lambda: {"nba", "reference"})
    assert generate._docs_stale({"nba/index.md": "x\n"}) == ["dropped_league/ (neither generated nor hand-authored)"]


def test_docs_stale_still_reports_rendered_files_when_the_docs_tree_is_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(generate, "DOCS", tmp_path / "absent")
    monkeypatch.setattr(generate, "_generated_docs_roots", lambda: {"nba"})
    assert generate._docs_stale({"nba/index.md": "x\n"}) == ["nba/index.md"]


def test_a_generic_schema_is_parsed_once_for_every_league():
    """A-36: ``reference_schema`` cached by ``(name, league)``, so a generic schema was parsed once per league."""
    base = generate.ROOT / "tools" / "codegen" / "schemas"
    name = next(p.stem for p in sorted(base.glob("*.yaml")) if not (base / p.stem).is_dir())
    assert generate.reference_schema(name, "nba") is generate.reference_schema(name, "wnba")


def test_the_coverage_allowlist_is_read_once():
    """A-36: ``_coverage_allowlist`` was re-read for every autodoc scope (~217 times per ``--check``)."""
    assert generate._coverage_allowlist() is generate._coverage_allowlist()


def test_a_subpackage_scope_is_checked_against_its_one_page(tmp_path, monkeypatch):
    """A non-league subpackage has no ``docs/docs/<scope>`` dir: its corpus is ``reference/subpackages/<scope>.md``."""
    page = tmp_path / "reference" / "subpackages" / "validation.md"
    page.parent.mkdir(parents=True)
    page.write_text("### Finding {#Finding}\n", encoding="utf-8", newline="\n")
    (tmp_path / "validation").mkdir()
    (tmp_path / "validation" / "index.md").write_text("### Rule {#Rule}\n", encoding="utf-8", newline="\n")
    monkeypatch.setattr(generate, "DOCS", tmp_path)
    generate._docs_corpus.cache_clear()
    try:
        corpus = generate._docs_corpus("validation")
        assert generate._is_documented("Finding", corpus) and not generate._is_documented("Rule", corpus)
    finally:
        generate._docs_corpus.cache_clear()
