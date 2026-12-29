"""Fail early on stale league docs before the full pre-push render.

The following codegen-drift-prepush hook is still mandatory. Shared inputs,
unknown scopes and cross-league effects need that full render. A standalone
invocation (python -m tools.hooks.check_changed_docs --since origin/main) checks the complete docs tree when no safe scope is known.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import PurePosixPath

from tools.codegen import generate


def changed_leagues(paths: list[str], leagues: list[str], *, before_full: bool = False) -> set[str] | None:
    """A shared generator, top-level export or unknown path needs a full render."""
    scopes = set()
    homes = {tuple(generate._league_module(league).split(".")): league for league in leagues}
    for path in paths:
        parts = PurePosixPath(path.replace("\\", "/")).parts
        if len(parts) >= 3 and parts[0] == "sportsdataverse":
            scope = homes.get(parts[1:3], parts[1]) if len(parts) >= 4 else parts[1]
        elif len(parts) >= 4 and parts[:2] == ("docs", "docs"):
            scope = parts[2]
        else:
            scope = None
        if scope not in leagues or ".." in parts:
            if before_full:
                continue
            return None
        scopes.add(scope)
        # WBB re-exports these functions and their docstrings verbatim.
        if scope == "mbb" and parts[2:] in {("mbb_ratings.py",), ("mbb_rapm.py",)} and "wbb" in leagues:
            scopes.add("wbb")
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


def check(paths: list[str], *, before_full: bool = False) -> list[str]:
    leagues = generate._doc_leagues()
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
    stale = check(paths, before_full=True) if args.before_full else check(paths)
    if stale:
        print("Regenerate with python tools/codegen/generate.py --docs", file=sys.stderr)
        print(*stale, sep="\n", file=sys.stderr)
    return int(bool(stale))


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
