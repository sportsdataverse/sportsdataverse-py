"""Report new complexity on edited files alongside the global quality gate."""

from __future__ import annotations

import argparse
import ast
import collections
import io
import re
import subprocess
import tokenize
import zipfile
from collections.abc import Iterator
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


def _snapshot(commit: str) -> Inventory:
    # Export only Python and lint inputs. Never import or execute the measured revision.
    data = subprocess.check_output(
        ["git", "archive", "--format=zip", "-0", commit, "--", "sportsdataverse/*.py", "pyproject.toml", ".gitignore"]
    )
    with TemporaryDirectory() as directory, zipfile.ZipFile(io.BytesIO(data)) as archive:
        archive.extractall(directory)
        return inventory(Path(directory))


def report(base: str, head: str) -> Iterator[str]:
    """List additions in descending order of file touches on the first-parent history."""
    start, end = _commit(base), _commit(head)
    before, after = _snapshot(start), _snapshot(end)
    paths = (
        subprocess.check_output(
            ["git", "log", "--first-parent", "-50", "--format=", "--no-renames", "--name-only", "-z", end, "--"]
        )
        .decode()
        .split("\0")
    )
    touches = collections.Counter(paths)
    yield f"{start[:12]} -> {end[:12]} | module edits in up to 50 first-parent commits ending at head"
    yield from _compare(before, after, touches)


def _compare(before: Inventory, after: Inventory, touches: collections.Counter[str]) -> Iterator[str]:
    for rule in RULES:
        old, new = (sum(count for (_, _, r), count in counts.items() if r == rule) for counts in (before, after))
        yield f"{rule}: {old} -> {new}"
    for sign, delta in (("+", after - before), ("-", before - after)):
        for rel, owner, rule in sorted(delta, key=lambda key: (-touches[key[0]], key)):
            yield f"{sign} {touches[rel]:2} | {rel} | {owner} | {rule} ({delta[rel, owner, rule]})"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument(
        "--scoreboard", metavar="HEAD_REF", help="compare full function inventories at base and HEAD_REF"
    )
    args = parser.parse_args()
    label = "Function" if args.scoreboard else "Changed-file"
    print(f"{label} quality findings (+ new, - removed)")
    for entry in report(args.base, args.scoreboard) if args.scoreboard else changes(args.base):
        print(entry)
