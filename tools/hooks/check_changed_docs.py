"""Fail early on stale league docs before the full pre-push render.

The following codegen-drift-prepush hook is still mandatory. Shared inputs,
unknown scopes and cross-league effects need that full render. A standalone
invocation (python -m tools.hooks.check_changed_docs --since origin/main) checks the complete docs tree when no safe scope is known.
"""

from __future__ import annotations

import argparse
import ast
import subprocess
import sys
from pathlib import PurePosixPath

from tools.codegen import generate


def _doc_consumers(homes: dict[tuple[str, ...], str]) -> dict[str, set[str]]:
    """Index real exports once per check, including callable aliases across leagues."""
    consumers: dict[str, set[str]] = {}
    for home, league in homes.items():
        # Loader-only pages need not have an importable package.
        if league not in generate._COVERAGE_LEAGUES:
            continue
        for _, fn in generate._module_public_callables(".".join(home)):
            consumers.setdefault(fn.__module__, set()).add(league)
    return consumers


def _owner(source: PurePosixPath, homes: dict[tuple[str, ...], str]) -> str | None:
    """Identify an owning league, leaving shared and ambiguous inputs for a full check."""
    parts = source.parts
    if ".." in parts:
        return None
    if len(parts) >= 4 and parts[:2] == ("docs", "docs"):
        return parts[2]
    # A removed re-export is invisible in today's module inventory.
    if len(parts) < 3 or parts[0] != "sportsdataverse" or source.suffix != ".py" or source.name == "__init__.py":
        return None
    return homes.get(parts[1:3]) or homes.get(parts[1:2])


def changed_leagues(paths: list[str], leagues: list[str], *, before_full: bool = False) -> set[str] | None:
    """Resolve source owners and every league that renders their public callables."""
    scopes: set[str] = set()
    modules: set[str] = set()
    homes = {tuple(generate._league_module(league).split(".")): league for league in leagues}
    for path in paths:
        source = PurePosixPath(path.replace("\\", "/"))
        scope = _owner(source, homes)
        if not scope or scope not in leagues:
            if before_full:
                continue
            return None
        scopes.add(scope)
        if source.suffix == ".py":
            modules.add(".".join(source.with_suffix("").parts))
    if modules:
        consumers = _doc_consumers(homes)
        for module in modules:
            scopes.update(consumers.get(module, ()))
    return scopes or None


def render_scopes(scopes: set[str], leagues: list[str]) -> dict[str, str]:
    """Use the full generator's league pages, section splits and final link rewrite."""
    pages: dict[str, str] = {}
    anchors: dict[str, dict[str, str]] = {}
    for position, league in enumerate(leagues):
        if league in scopes:
            generate._render_league_docs(league, position, pages, anchors)
    generate._relink_see_also(pages, anchors)
    return {key: value.rstrip() + "\n" for key, value in pages.items()}


def _export_bindings(source: bytes) -> set[tuple[str, str]]:
    """Conservative identities for potential exports, independent of function bodies."""
    bindings: set[tuple[str, str]] = set()
    for node in ast.parse(source).body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            bindings.add((node.name, type(node).__name__))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                bindings.add((alias.asname or alias.name.partition(".")[0], alias.name))
        elif isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
            target = node.value.func
            if (
                isinstance(target, ast.Attribute)
                and isinstance(target.value, ast.Name)
                and target.value.id == "__all__"
            ):
                bindings.add(("__all__", ast.dump(node.value)))
        elif isinstance(node, ast.ImportFrom):
            owner = "." * node.level + (node.module or "")
            for alias in node.names:
                bindings.add((alias.asname or alias.name, f"{owner}:{alias.name}"))
        elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if isinstance(target, ast.Name) and node.value is not None:
                    bindings.add((target.id, ast.dump(node.value)))
    return {(name, origin) for name, origin in bindings if name == "__all__" or not name.startswith("_")}


def _lost_binding(base: str, path: str) -> bool:
    """A re-export can disappear from the current consumer map. Never import old code."""
    path = path.replace("\\", "/")
    previous = subprocess.run(["git", "show", f"{base}:{path}"], cwd=generate.ROOT, capture_output=True, check=False)
    if previous.returncode:
        # New file or unavailable history. Let the full render decide.
        return True
    try:
        return bool(_export_bindings(previous.stdout) - _export_bindings((generate.ROOT / path).read_bytes()))
    except (OSError, SyntaxError):
        return True


def check(paths: list[str], *, before_full: bool = False, base: str | None = None) -> list[str]:
    leagues = generate._doc_leagues()
    # Current exports cannot identify consumers of a deleted module.
    if not before_full and any(
        path.endswith(".py") and not (generate.ROOT / path.replace("\\", "/")).is_file() for path in paths
    ):
        return generate._docs_stale()
    if base and any(_lost_binding(base, path) for path in paths if path.endswith(".py")):
        return generate._docs_stale()
    scopes = changed_leagues(paths, leagues, before_full=before_full)
    if scopes is None:
        if before_full:
            print("Shared or unknown inputs will be verified by the full codegen hook.")
            return []
        return generate._docs_stale()
    pages = render_scopes(scopes, leagues)
    stale = [rel for rel, text in pages.items() if generate._differs(generate.DOCS / rel, text)]
    # A removed export can retire a whole family page. Scope orphan detection to
    # generated league roots, just like the full generator.
    for league in sorted(scopes):
        for path in sorted((generate.DOCS / league).rglob("*")):
            if path.is_file() and (rel := path.relative_to(generate.DOCS).as_posix()) not in pages:
                stale.append(f"{rel} (orphan)")
    return stale


def main(paths: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--since", metavar="BASE", help="check the working tree against the merge base, e.g. origin/main")
    mode.add_argument("--before-full", action="store_true")
    parser.add_argument("files", nargs="*")
    args = parser.parse_args(paths)
    paths = args.files
    # Explicit paths can lose an export too. Compare working files with HEAD
    # unless the caller supplies a broader comparison via --since.
    base = "HEAD"
    if args.since:
        base = subprocess.check_output(
            ["git", "merge-base", "--", args.since, "HEAD"], cwd=generate.ROOT, text=True
        ).strip()
        inputs = [
            ":(glob)sportsdataverse/**/*.py",
            "docs/docs",
            "tools/codegen",
            "tools/hooks/sync_docs_changelog.py",
            "CHANGELOG.md",
            "changelog.d",
        ]
        for command in (
            ["git", "diff", "--no-renames", "--name-only", "-z", base],
            ["git", "ls-files", "--others", "--exclude-standard", "-z"],
        ):
            changes = subprocess.check_output([*command, "--", *inputs], cwd=generate.ROOT)
            paths.extend(path.decode("utf-8") for path in changes.split(b"\0") if path)
        if not paths:
            return 0

    # The pre-push stage runs the mandatory full drift hook after this
    # preview. Running the entire corpus twice on shared changes buys nothing.
    stale = check(paths, before_full=True) if args.before_full else check(paths, base=base)
    if stale:
        print("Regenerate with python tools/codegen/generate.py --docs", file=sys.stderr)
        print(*stale, sep="\n", file=sys.stderr)
    return int(bool(stale))


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
