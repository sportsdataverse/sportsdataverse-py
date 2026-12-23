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
    ("_common.factor_rapm", "nba.nba_rapm"),
    ("_common.game_flow", "mbb.mbb_game_predict"),
    ("_common.game_flow", "nba.nba_game_page"),
    ("_common.game_flow", "nba.nba_game_predict"),
    ("_common.official_seasons", "mbb.mbb_team_ratings"),
    ("_common.official_seasons", "nba.nba_game_page"),
    ("_common.play_style", "mbb.mbb_player_value_constants"),
    ("_basketball_game_state", "nba.nba_possession_flags"),
    ("_basketball_possession_context", "nba.nba_game_page"),
    ("_basketball_possession_context", "nba.nba_second_chance"),
    ("_common_espn_parsers", "golf.golf_espn_parsers"),
    ("_common_espn_parsers", "tennis.tennis_espn_parsers"),
    ("_espn_basketball_pbp", "basketball.espn_v3_placement"),
    ("basketball.espn_v3_placement", "nba.nba_enhanced_pbp"),
    ("dl_utils", "mbb.mbb_ncaa_fetch"),
    ("football.spring_football_constants", "nfl.model_vars"),
    ("football.spring_football_ep_wp", "nfl.ep_wp"),
    ("football.spring_football_ep_wp", "nfl.model_vars"),
    ("validation.box_reconcile", "football.box"),
    ("validation.box_reconcile", "football.usage_box"),
    ("validation.pbp_invariants", "cfb._play_prep"),
    ("validation.pbp_invariants", "cfb.cfb_pbp"),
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
        elif isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant):
            # Include literal imports inside lazy functions. Computed league dispatch is outside this static check.
            target = node.args[0].value
            if isinstance(target, str) and ast.unparse(node.func) in {
                "import_module",
                "importlib.import_module",
                "__import__",
            }:
                base = package
                if target.startswith(".") and ast.unparse(node.func) != "__import__":
                    arg = (
                        node.args[1]
                        if len(node.args) > 1
                        else next((kw.value for kw in node.keywords if kw.arg == "package"), None)
                    )
                    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                        base = arg.value
                result.add(resolve_name(target, base))
    return result


def test_relative_and_local_imports_count() -> None:
    tree = ast.parse(
        "def call():\n    from .. import nba\n    from ..cfb import cfb_pbp\n    import sportsdataverse.nfl\n    importlib.import_module('..wnba', __package__)"
    )
    assert _dependencies(tree, "sportsdataverse._common") == {
        "sportsdataverse.nba",
        "sportsdataverse.cfb",
        "sportsdataverse.nfl",
        "sportsdataverse.wnba",
    }


def test_lazy_imports_can_specify_another_package() -> None:
    tree = ast.parse(
        "importlib.import_module('.nba', 'sportsdataverse')\n"
        "import_module('.cfb', package='sportsdataverse')\n"
        "import_module('.other', package=__package__)"
    )
    assert _dependencies(tree, "sportsdataverse._common") == {
        "sportsdataverse.nba",
        "sportsdataverse.cfb",
        "sportsdataverse._common.other",
    }


def _shared_paths() -> set[Path]:
    """Check the infrastructure, shared parser code and sport-wide helpers.

    Subpackages under basketball and football implement specific leagues or
    dispatch between them. The modules directly in those folders are shared.
    """
    paths = {PACKAGE / name for name in ("dl_utils.py", "errors.py", "cache.py", "config.py")}
    for pattern in ("_common*.py", "_espn*.py", "_basketball*.py", "_parser*.py", "_codegen*.py"):
        paths.update(PACKAGE.glob(pattern))
    for folder in ("_common", "providers", "registry", "schemas", "validation"):
        paths.update((PACKAGE / folder).rglob("*.py"))
    for folder in ("football", "basketball"):
        paths.update((PACKAGE / folder).glob("*.py"))
    return paths


def test_shared_code_has_no_new_sport_dependencies() -> None:
    infrastructure = {"_common", "analytics", "parsed", "providers", "registry", "schemas", "validation"}
    sports = {p.parent.name for p in PACKAGE.glob("*/__init__.py")} - infrastructure
    found = set()
    for path in _shared_paths():
        package = ".".join(path.parent.relative_to(ROOT).parts)
        source = ".".join(path.relative_to(PACKAGE).with_suffix("").parts)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for target in _dependencies(tree, package):
            if not target.startswith("sportsdataverse."):
                continue
            relative = target.removeprefix("sportsdataverse.")
            area = relative.split(".")[0]
            if area in sports and area != source.split(".")[0]:
                found.add((source, relative))
    assert found == LEGACY, "Pass league inputs into shared code or remove a retired legacy dependency"
