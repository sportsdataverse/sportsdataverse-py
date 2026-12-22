"""Exercise the generator's build and check routes with committed module bytes."""

from __future__ import annotations

from pathlib import Path

import pytest

from tools.codegen import generate, output_plan


@pytest.fixture
def package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Use real endpoint specs with a blank destination package."""
    live = tmp_path / "sportsdataverse"
    monkeypatch.setattr(generate, "ROOT", tmp_path)
    monkeypatch.setattr(generate, "LIVE", live)
    monkeypatch.setattr(generate, "OUT", tmp_path / "staging")
    # The committed sources are already formatted. Keep these tests independent of the
    # Ruff config discovered in a temp directory outside the repo.
    monkeypatch.setattr(generate, "_ruff_format", lambda *paths: None)
    monkeypatch.setattr(generate, "_ruff_format_dir", lambda path: None)
    return live


def _read(relative: str) -> str:
    source = Path(__file__).resolve().parents[2] / "sportsdataverse" / relative
    return source.read_bytes().decode("utf-8")


def test_build_and_check_route_native_modules_to_the_same_packages(package, monkeypatch):
    paths = {"mls": "soccer/mls/mls_api.py", "del": "hockey/del_/del_esports.py", "nhl": "nhl/nhl_api_web.py"}
    for relative in paths.values():
        (package / relative).parent.mkdir(parents=True)
    rendered = {Path(rel).stem: (prefix, _read(rel)) for prefix, rel in paths.items()}
    monkeypatch.setattr(generate, "_render_flat_all", lambda: rendered)

    assert generate.build_flat_live() == sorted(package / rel for rel in paths.values())
    assert generate._flat_stale() == []
    for relative in paths.values():
        assert (package / relative).read_bytes() == _read(relative).encode("utf-8")
    missing = package / paths["del"]
    missing.unlink()
    assert generate._flat_stale() == [str(missing.relative_to(package.parent))]


def test_loaders_are_written_before_schema_scan_and_checked_together(package, monkeypatch):
    loader = package / "nhl" / "nhl_loaders.py"
    schemas = package / "_returns_schemas.py"
    source = _read("nhl/nhl_loaders.py")

    def scan() -> str:
        # render_returns_schemas scans the package on disk, including these loaders.
        assert loader.read_bytes() == source.encode("utf-8")
        return _read("_returns_schemas.py")

    monkeypatch.setattr(generate, "_render_loaders_all", lambda: {"nhl": source})
    monkeypatch.setattr(generate, "render_returns_schemas", scan)
    expected = sorted([loader, schemas])
    assert generate.build_loaders_live() == expected
    assert generate.build_loaders_live() == expected
    init = loader.with_name("__init__.py").read_text(encoding="utf-8")
    assert init.count("from sportsdataverse.nhl.nhl_loaders import *") == 1
    assert generate._loaders_stale() == []
    schemas.unlink()
    assert generate._loaders_stale() == [str(schemas.relative_to(package.parent))]


def test_check_never_silently_drops_a_same_named_output():
    with pytest.raises(ValueError, match="basenames"):
        output_plan.for_check({Path("a/common.py"): "a", Path("b/common.py"): "b"})
