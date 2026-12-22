"""Keep cross-sport utilities from reaching into concrete providers and leagues."""

from __future__ import annotations

import ast
from importlib.util import resolve_name
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "sportsdataverse"

# Legacy call sites, each tracked at module granularity. Delete a pair when
# that module's league-specific inputs move to its caller.
LEGACY = {
    ("factor_rapm", "nba.nba_rapm"),
    ("game_flow", "mbb.mbb_game_predict"),
    ("game_flow", "nba.nba_game_page"),
    ("game_flow", "nba.nba_game_predict"),
    ("official_seasons", "mbb.mbb_team_ratings"),
    ("official_seasons", "nba.nba_game_page"),
    ("play_style", "mbb.mbb_player_value_constants"),
}


def _dependencies(tree: ast.Module, package: str) -> set[str]:
    result = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            result.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = resolve_name("." * node.level + (node.module or ""), package)
            if module == "sportsdataverse":
                result.update(f"{module}.{alias.name}" for alias in node.names)
            else:
                result.add(module)
    return result


def test_relative_and_local_imports_count() -> None:
    tree = ast.parse(
        "def call():\n    from .. import nba\n    from ..cfb import cfb_pbp\n    import sportsdataverse.nfl"
    )
    assert _dependencies(tree, "sportsdataverse._common") == {
        "sportsdataverse.nba",
        "sportsdataverse.cfb",
        "sportsdataverse.nfl",
    }


def test_shared_code_has_no_new_sport_dependencies() -> None:
    shared = PACKAGE / "_common"
    infrastructure = {"_common", "analytics", "parsed", "providers", "registry", "schemas", "validation"}
    sports = {p.parent.name for p in PACKAGE.glob("*/__init__.py")} - infrastructure
    found = set()
    for path in shared.rglob("*.py"):
        package = ".".join(path.parent.relative_to(ROOT).parts)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for target in _dependencies(tree, package):
            if not target.startswith("sportsdataverse."):
                continue
            relative = target.removeprefix("sportsdataverse.")
            if relative.split(".")[0] in sports:
                found.add((path.relative_to(shared).with_suffix("").as_posix(), relative))
    assert found == LEGACY, "Pass league inputs into shared code or remove a retired legacy dependency"
