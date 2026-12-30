"""Compare Python findings in two revisions without importing either one.

Run from the repository root with BASE and optional --lint HEAD to see counts
by rule and function, or --functions HEAD to classify changes. Moves and copies
mean identical parsed definitions, ignoring their names. Matches are paired in
path order when multiple sources have the same body, not historical provenance.
"""

from __future__ import annotations

import argparse
import ast
import collections
import hashlib
import io
import re
import subprocess
import tokenize
import zipfile
from collections.abc import Callable, Iterator
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

if TYPE_CHECKING or __package__:
    from . import quality_scoreboard as scoreboard
else:
    import quality_scoreboard as scoreboard


def _owned(node: ast.AST, owner: str = "") -> Iterator[tuple[ast.AST, str]]:
    if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
        owner = f"{owner}.{node.name}" if owner else node.name
    if isinstance(node, ast.expr):  # Expressions cannot contain function or exception-handler statements.
        return
    yield node, owner
    for child in ast.iter_child_nodes(node):
        yield from _owned(child, owner)


def _limits(node: ast.FunctionDef | ast.AsyncFunctionDef) -> Iterator[int]:
    if node.end_lineno is None:
        raise ValueError(f"Missing end position for {node.name}")
    return (n for n in (100, 200) if node.end_lineno - node.lineno + 1 > n)


def findings(text: str) -> collections.Counter[str]:
    """Compare stable owner names, preserving duplicate findings within one scope."""
    counts: collections.Counter[str] = collections.Counter()
    scopes: dict[int, str] = {}

    for node, owner in _owned(ast.parse(text)):
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.end_lineno is None:
                raise ValueError(f"Missing end position for {owner}")
            for line in range(node.lineno, node.end_lineno + 1):
                scopes[line] = owner
            if not isinstance(node, ast.ClassDef):
                for threshold in _limits(node):
                    counts[f"{owner} exceeds {threshold} lines"] += 1
        if isinstance(node, ast.ExceptHandler):
            types = node.type.elts if isinstance(node.type, ast.Tuple) else [node.type]
            if any(t is None or isinstance(t, ast.Name) and t.id in {"Exception", "BaseException"} for t in types):
                counts[f"{owner or 'module'} catches broad exceptions"] += 1

    for token in tokenize.generate_tokens(io.StringIO(text).readline):
        if token.type == tokenize.COMMENT and re.match(r"#\s*type:\s*ignore\b", token.string):
            counts[f"{scopes.get(token.start[0], 'module')} uses {token.string.strip()}"] += 1
    return counts


def changes(base: str, head: str = "HEAD") -> Iterator[str]:
    """Read both snapshots by object ID. Renames remove one path and add another."""
    start, end = _commit(base), _commit(head)
    fields = (
        subprocess.check_output(
            [
                "git",
                "diff",
                "--no-renames",
                "--diff-filter=AMDT",
                "--name-status",
                "-z",
                start,
                end,
                "--",
                "sportsdataverse",
            ]
        )
        .decode()
        .split("\0")[:-1]
    )
    for status, name in zip(fields[::2], fields[1::2], strict=True):
        if not name.endswith(".py"):
            continue
        before = collections.Counter() if status == "A" else _file_findings(start, name)
        after = collections.Counter() if status == "D" else _file_findings(end, name)
        for sign, delta in (("+", after - before), ("-", before - after)):
            for label, count in sorted(delta.items()):
                yield f"{sign} {name} | {label} ({count})"


def _file_findings(commit: str, name: str) -> collections.Counter[str]:
    return findings(subprocess.check_output(["git", "show", f"{commit}:{name}"]).decode("utf-8-sig"))


Inventory = collections.Counter[tuple[str, str, str]]
RULES = ("over 100 lines", "over 200 lines", "C901")


def inventory(root: Path) -> Inventory:
    """Measure full snapshots so deleted files and generated transitions count too."""
    files = scoreboard.handwritten_files(root)
    complex_rows: dict[str, set[int]] = collections.defaultdict(set)
    for rel, code, _, line in scoreboard.ruff_diagnostics(root, "--config", "lint.ignore = []", "--select", "C901"):
        if code == "C901" and rel in files:
            complex_rows[rel].add(line)
    result: Inventory = collections.Counter()
    for rel, path in files.items():
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"), filename=rel)
        for node, owner in _owned(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for threshold in _limits(node):
                    result[rel, owner, f"over {threshold} lines"] += 1
                if node.lineno in complex_rows[rel]:
                    result[rel, owner, "C901"] += 1
                    complex_rows[rel].remove(node.lineno)
        if complex_rows[rel]:
            raise ValueError(f"Unmatched C901 rows in {rel}: {sorted(complex_rows[rel])}")
    return result


def _commit(ref: str) -> str:
    return subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}"], text=True
    ).strip()


def lint_inventory(root: Path) -> Inventory:
    """Attribute the scoreboard rules to their innermost owning definition."""
    files = scoreboard.handwritten_files(root)
    rows: dict[str, list[tuple[str, int]]] = collections.defaultdict(list)
    for rel, code, line in scoreboard.lint_diagnostics(root):
        if rel in files:
            rows[rel].append((code, line))
    result: Inventory = collections.Counter()
    for rel, diagnostics in rows.items():
        tree = ast.parse(files[rel].read_text(encoding="utf-8", errors="replace"), filename=rel)
        scopes: dict[int, str] = {}
        for node, owner in _owned(tree):
            if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                line = node.decorator_list[0].lineno if node.decorator_list else node.lineno
                for n in range(line, (node.end_lineno or node.lineno) + 1):
                    scopes[n] = owner
        for code, line in diagnostics:
            result[rel, scopes.get(line, "<module>"), code] += 1
    return result


def function_inventory(root: Path) -> Inventory:
    """Compare parsed definitions including signatures, decorators and docstrings."""
    result: Inventory = collections.Counter()
    for rel, path in scoreboard.handwritten_files(root).items():
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"), filename=rel)
        for node, owner in _owned(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                # Renaming the function itself doesn't change its contents.
                node.name = ""
                digest = hashlib.sha256(ast.dump(node).encode()).hexdigest()
                result[rel, owner, digest] += 1
    return result


def function_changes(before: Inventory, after: Inventory) -> Iterator[str]:
    """Distinguish exact copies and moves from edits without guessing at partial matches."""
    removed, added = before - after, after - before
    remains = {body for _, _, body in before & after}
    sources: dict[str, list[tuple[str, str, str]]] = collections.defaultdict(list)
    for old in sorted(removed, reverse=True):
        sources[old[2]].extend([old] * removed[old])
    for key in sorted(added.elements()):
        rel, owner, body = key
        if sources[body]:
            old = sources[body].pop()
            removed[old] -= 1
            remains.add(body)
            added[key] -= 1
            yield f"move | {rel} | {owner} | from {old[0]} | {old[1]}"
        elif body in remains:
            added[key] -= 1
            yield f"copy | {rel} | {owner}"
    old_names = collections.Counter((rel, owner) for rel, owner, _ in removed.elements())
    for rel, owner, _ in sorted(added.elements()):
        if old_names[rel, owner]:
            old_names[rel, owner] -= 1
            yield f"edit | {rel} | {owner}"
        else:
            yield f"add | {rel} | {owner}"
    for rel, owner in sorted(old_names.elements()):
        yield f"remove | {rel} | {owner}"


def _snapshot(commit: str, measure: Callable[[Path], Inventory] = inventory) -> Inventory:
    # Export only Python and lint inputs. Never import or execute the measured revision.
    data = subprocess.check_output(
        ["git", "archive", "--format=zip", "-0", commit, "--", "sportsdataverse/*.py", "pyproject.toml", ".gitignore"]
    )
    with TemporaryDirectory() as directory, zipfile.ZipFile(io.BytesIO(data)) as archive:
        archive.extractall(directory)
        return measure(Path(directory))


def report(base: str, head: str, *, lint: bool = False) -> Iterator[str]:
    """List additions in descending order of file touches on the first-parent history."""
    start, end = _commit(base), _commit(head)
    measure = lint_inventory if lint else inventory
    before, after = _snapshot(start, measure), _snapshot(end, measure)
    paths = (
        subprocess.check_output(
            ["git", "log", "--first-parent", "-50", "--format=", "--no-renames", "--name-only", "-z", end, "--"]
        )
        .decode()
        .split("\0")
    )
    touches = collections.Counter(paths)
    yield f"{start[:12]} -> {end[:12]} | module edits in up to 50 first-parent commits ending at head"
    rules = tuple(sorted({key[2] for key in before.keys() | after.keys()})) if lint else RULES
    yield from _compare(before, after, touches, rules)


def _compare(
    before: Inventory, after: Inventory, touches: collections.Counter[str], rules: tuple[str, ...] = RULES
) -> Iterator[str]:
    for rule in rules:
        old, new = (sum(count for (_, _, r), count in counts.items() if r == rule) for counts in (before, after))
        yield f"{rule}: {old} -> {new}"
    for sign, delta in (("+", after - before), ("-", before - after)):
        for rel, owner, rule in sorted(delta, key=lambda key: (-touches[key[0]], key)):
            yield f"{sign} {touches[rel]:2} | {rel} | {owner} | {rule} ({delta[rel, owner, rule]})"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--scoreboard", metavar="HEAD_REF", help="compare complexity inventories")
    mode.add_argument("--lint", metavar="HEAD_REF", help="compare all scoreboard lint rules by owner")
    mode.add_argument("--functions", metavar="HEAD_REF", help="identify exact function copies, moves and edits")
    args = parser.parse_args()
    if args.functions:
        start, end = _commit(args.base), _commit(args.functions)
        entries = function_changes(_snapshot(start, function_inventory), _snapshot(end, function_inventory))
    elif args.lint or args.scoreboard:
        print("Function quality findings (+ new, - removed)")
        entries = report(args.base, args.lint or args.scoreboard, lint=bool(args.lint))
    else:
        print("Changed-file quality findings (+ new, - removed)")
        entries = changes(args.base)
    for entry in entries:
        print(entry)
