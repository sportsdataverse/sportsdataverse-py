"""Guard: no new `build_player_code` call site may bypass the box roster.

This test exists because the fix for sibling player codes shipped THREE
times before it was complete. `validate_box_score` widens colliding codes
(`MarkieffMorris` / `MarcusMorris`), and any path that later re-derives a
code from a name with `build_player_code` silently un-widens it -- the two
siblings collapse back onto one code, one wins the roster match, and the
other DISAPPEARS from the output.

The first pass fixed 4 sites in two modules. It missed 8 more in three other
modules, and the miss was invisible: games parsed, counts looked healthy, and
NIU 2014-15 (the Armstead brothers) produced lineups for 3 of 30 games.

Greping two modules is not a check. This is.

`code_from_box` is the roster-resolving entry point; use it anywhere a box
lineup is reachable.

**The allowlist is keyed per CALL SITE, not per module, and pins an exact
count.** A module-level allowlist would let a new unguarded call inside an
already-listed module pass -- which is this very bug at a finer grain, and
several allowlisted modules (`mbb_ncaa_shot_parser`, `mbb_ncaa_stints`) hold
BOTH a legitimate no-roster path and roster-aware paths. Identity is
`(module, enclosing qualname)` rather than a line number, so the guard
survives reformatting but still fails on a genuinely new site -- and the
pinned count fails on a second call added to an already-listed function.
"""

from __future__ import annotations

import ast
from collections import Counter
from functools import lru_cache
from pathlib import Path

_PKG = Path(__file__).resolve().parents[2] / "sportsdataverse"

#: (module, enclosing qualname) -> (expected number of calls, why no roster).
#: Adding an entry is a deliberate act: state why a roster is unreachable there.
_ALLOWED: "dict[tuple[str, str], tuple[int, str]]" = {
    ("mbb/mbb_ncaa_boxscore_parser.py", "validate_box_score"): (
        1,
        "THE site that derives and widens the roster codes",
    ),
    ("mbb/mbb_ncaa_names.py", "code_from_box"): (1, "fallback for a name absent from the roster"),
    ("mbb/mbb_ncaa_names.py", "tidy_player"): (1, "builds a lookup key, not an emitted code"),
    ("mbb/mbb_ncaa_pbp_glue.py", "extract_player_from_ev"): (1, "opponent path -- team is None, no roster"),
    ("mbb/mbb_ncaa_roster_parser.py", "_roster_player"): (1, "parses one row of the roster PAGE; it is the source"),
    ("mbb/mbb_ncaa_shot_parser.py", "parse_shot_html"): (1, "opponent path -- team is None, no roster"),
    ("mbb/mbb_ncaa_stints.py", "_code"): (1, "fallback only when the caller has no box lineup"),
    ("scrape/ncaa/identity.py", "load_roster_index"): (1, "runs off a name list, not a box lineup"),
}


_TARGET = "build_player_code"


class _Collector(ast.NodeVisitor):
    """Records every `build_player_code` call with its enclosing qualname.

    Resolves LOCAL ALIASES first (`from ... import build_player_code as bpc`),
    because matching only the literal name would let `bpc(...)` slip past the
    guard entirely -- a guard with a trivially-evadable detector is worse than
    none, since it reads as coverage. Attribute calls (`mod.build_player_code`)
    are matched on the attribute name.
    """

    def __init__(self) -> None:
        self.stack: "list[str]" = []
        self.sites: "list[str]" = []
        self.lines: list[int] = []
        self.aliases: "set[str]" = {_TARGET}

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        for a in node.names:
            if a.name == _TARGET:
                self.aliases.add(a.asname or a.name)
        self.generic_visit(node)

    def _scoped(self, node: "ast.AST") -> None:
        self.stack.append(getattr(node, "name", "?"))
        self.generic_visit(node)
        self.stack.pop()

    visit_FunctionDef = _scoped
    visit_AsyncFunctionDef = _scoped
    visit_ClassDef = _scoped

    def visit_Call(self, node: ast.Call) -> None:
        fn = node.func
        if isinstance(fn, ast.Name):
            hit = fn.id in self.aliases
        else:
            hit = getattr(fn, "attr", None) == _TARGET
        if hit:
            self.lines.append(node.lineno)
            self.sites.append(".".join(self.stack) if self.stack else "<module>")
        self.generic_visit(node)


@lru_cache(maxsize=1)
def _locations() -> dict[tuple[str, str], list[int]]:
    found: dict[tuple[str, str], list[int]] = {}
    for path in sorted(_PKG.rglob("*.py")):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except SyntaxError:  # pragma: no cover - not expected in-tree
            continue
        c = _Collector()
        c.visit(tree)
        mod = path.relative_to(_PKG).as_posix()
        for qual, line in zip(c.sites, c.lines, strict=True):
            found.setdefault((mod, qual), []).append(line)
    return found


def _call_sites() -> Counter[tuple[str, str]]:
    return Counter({key: len(lines) for key, lines in _locations().items()})


def _describe_changes(expected: dict[tuple[str, str], int]) -> str:
    actual = _locations()
    changes = []
    for mod, qual in sorted(expected.keys() | actual.keys()):
        lines = actual.get((mod, qual), [])
        count = expected.get((mod, qual), 0)
        if len(lines) != count:
            where = ", ".join(str(n) for n in lines) or "none"
            changes.append(f"{mod}::{qual} expected {count}, found {len(lines)} at lines {where}")
    return "\n".join(changes)


def test_call_sites_match_the_allowlist_exactly() -> None:
    """New sites fail; extra calls in an allowlisted function fail too."""
    found = _call_sites()
    expected = {k: v[0] for k, v in _ALLOWED.items()}
    added = {k: n for k, n in found.items() if k not in expected}
    grown = {k: (expected[k], n) for k, n in found.items() if k in expected and n != expected[k]}
    assert not added, (
        f"build_player_code called at un-allowlisted site(s): {sorted(added)}. {_describe_changes(expected)}\n"
        "Use code_from_box(name, box_lineup, team) so a widened sibling code is not "
        "silently re-derived; if the roster is genuinely unreachable, add the site "
        "to _ALLOWED with the reason."
    )
    assert not grown, (
        f"call count changed at allowlisted site(s) (expected, found): {grown}\n{_describe_changes(expected)}"
    )


def test_allowlist_has_no_stale_entries() -> None:
    """An exemption that outlives its call site stops being a guard."""
    found = _call_sites()
    stale = sorted(k for k in _ALLOWED if k not in found)
    assert not stale, (
        f"_ALLOWED lists sites with no build_player_code call: {stale}\n{_describe_changes({k: v[0] for k, v in _ALLOWED.items()})}"
    )


def test_the_guard_can_actually_fail() -> None:
    """The detector finds real calls -- a guard matching nothing passes vacuously."""
    found = _call_sites()
    assert sum(found.values()) >= 8, f"expected the known call sites, found {sum(found.values())}"
    assert ("mbb/mbb_ncaa_names.py", "code_from_box") in found


def test_an_aliased_import_cannot_evade_the_guard() -> None:
    """`from ... import build_player_code as bpc` then `bpc(...)` must count.

    Matching only the literal name would make the guard trivially evadable,
    which is worse than no guard: it reads as coverage while catching nothing.
    """
    src = (
        "from sportsdataverse.mbb.mbb_ncaa_stints import build_player_code as bpc\n"
        "def sneaky(name, team):\n"
        "    return bpc(name, team)\n"
    )
    c = _Collector()
    c.visit(ast.parse(src))
    assert c.sites == ["sneaky"], c.sites


def test_module_qualified_calls_are_detected() -> None:
    """`mod.build_player_code(...)` counts too."""
    src = "import sportsdataverse.mbb.mbb_ncaa_stints as m\ndef f(n, t):\n    return m.build_player_code(n, t)\n"
    c = _Collector()
    c.visit(ast.parse(src))
    assert c.sites == ["f"], c.sites


def test_roster_move_diagnostic_shows_both_sites_and_current_line() -> None:
    module = "mbb/mbb_ncaa_roster_parser.py"
    former = {k: v[0] for k, v in _ALLOWED.items()}
    former[module, "parse_roster"] = former.pop((module, "_roster_player"))
    message = _describe_changes(former)
    assert "parse_roster expected 1, found 0" in message
    assert "_roster_player expected 0, found 1" in message
    (line,) = _locations()[module, "_roster_player"]
    assert f"at lines {line}" in message
    assert _TARGET in (_PKG / module).read_text(encoding="utf-8").splitlines()[line - 1]
