"""Fail early on stale league docs before the full pre-push render.

The following codegen-drift-prepush hook is still mandatory. Shared inputs,
unknown scopes and cross-league effects need that full render. A standalone
invocation also checks the complete docs tree when no safe scope is known.
"""

from __future__ import annotations

import sys
from pathlib import PurePosixPath

from tools.codegen import generate


def changed_leagues(paths: list[str], leagues: list[str]) -> set[str] | None:
    """A shared generator, top-level export or unknown path needs a full render."""
    scopes = set()
    for path in paths:
        parts = PurePosixPath(path.replace("\\", "/")).parts
        if len(parts) >= 3 and parts[0] == "sportsdataverse":
            scope = parts[1]
        elif len(parts) >= 4 and parts[:2] == ("docs", "docs"):
            scope = parts[2]
        else:
            return None
        if scope not in leagues or ".." in parts:
            return None
        scopes.add(scope)
        # WBB re-exports these ratings functions and their docstrings verbatim.
        if parts == ("sportsdataverse", "mbb", "mbb_ratings.py") and "wbb" in leagues:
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


def check(paths: list[str]) -> list[str]:
    leagues = generate._doc_leagues()
    scopes = changed_leagues(paths, leagues)
    if scopes is None:
        return generate._docs_stale()
    pages = render_scopes(scopes, leagues)
    return [rel for rel, text in pages.items() if generate._differs(generate.DOCS / rel, text)]


def main(paths: list[str]) -> int:
    # pre-commit runs the mandatory, full drift hook immediately after this
    # preview. Running the entire corpus twice on shared changes buys nothing.
    if paths[:1] == ["--before-full"]:
        leagues = generate._doc_leagues()
        paths = [path for path in paths[1:] if changed_leagues([path], leagues)]
        if not paths:
            print("Shared or unknown inputs will be verified by the full codegen hook.")
            return 0
    stale = check(paths)
    if stale:
        print("Regenerate with python tools/codegen/generate.py --docs", file=sys.stderr)
        print(*stale, sep="\n", file=sys.stderr)
    return int(bool(stale))


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
