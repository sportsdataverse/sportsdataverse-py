"""Report new complexity on edited files alongside the global quality gate."""

from __future__ import annotations

import argparse
import ast
import collections
import io
import re
import subprocess
import tokenize


def findings(text: str) -> collections.Counter[str]:
    """Compare stable owner names, preserving duplicate findings within one scope."""
    counts: collections.Counter[str] = collections.Counter()
    scopes: dict[int, str] = {}

    def visit(node, owner):
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            owner = f"{owner}.{node.name}" if owner else node.name
            for line in range(node.lineno, node.end_lineno + 1):
                scopes[line] = owner
            if not isinstance(node, ast.ClassDef):
                for threshold in (100, 200):
                    if node.end_lineno - node.lineno + 1 > threshold:
                        counts[f"{owner} exceeds {threshold} lines"] += 1
        if isinstance(node, ast.ExceptHandler):
            types = node.type.elts if isinstance(node.type, ast.Tuple) else [node.type]
            if any(t is None or isinstance(t, ast.Name) and t.id in {"Exception", "BaseException"} for t in types):
                counts[f"{owner or 'module'} catches broad exceptions"] += 1
        for child in ast.iter_child_nodes(node):
            visit(child, owner)

    visit(ast.parse(text), "")
    for token in tokenize.generate_tokens(io.StringIO(text).readline):
        if token.type == tokenize.COMMENT and re.match(r"#\s*type:\s*ignore\b", token.string):
            counts[f"{scopes.get(token.start[0], 'module')} uses {token.string.strip()}"] += 1
    return counts


def changes(base):
    files = (
        subprocess.check_output(
            [
                "git",
                "diff",
                "--no-renames",
                "--diff-filter=AM",
                "--name-only",
                "-z",
                base,
                "HEAD",
                "--",
                "sportsdataverse",
            ]
        )
        .decode()
        .split("\0")
    )
    for name in sorted(filter(None, files)):
        if not name.endswith(".py"):
            continue
        previous = subprocess.run(["git", "show", f"{base}:{name}"], capture_output=True)
        if previous.returncode and subprocess.check_output(["git", "ls-tree", base, "--", name]):
            raise RuntimeError(f"Cannot read {name} at {base}")
        before = findings(previous.stdout.decode("utf-8-sig"))
        after = findings(subprocess.check_output(["git", "show", f"HEAD:{name}"]).decode("utf-8-sig"))
        for sign, delta in (("+", after - before), ("-", before - after)):
            for label, count in sorted(delta.items()):
                yield f"{sign} {name} | {label} ({count})"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    print("Changed-file quality findings (+ new, - removed)")
    for entry in changes(parser.parse_args().base):
        print(entry)
