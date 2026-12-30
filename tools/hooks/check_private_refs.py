"""Fail when a file names the maintainers' private reference material.

The repo is public and its docstrings render on the docs site, so a pointer to a private repo or to one of
its files tells a reader nothing; provenance is the fact itself or a public source. The pattern is the docs
leak gate's (``generate._INTERNAL_LEAK_PATTERNS["private repository"]``) plus the private endpoint notes.

pre-commit passes the staged files (instant); ``tests/test_no_private_references.py`` runs the same
check over every tracked file. Usage: ``python tools/hooks/check_private_refs.py FILE...``
"""

from __future__ import annotations

import re
import sys
from collections.abc import Iterable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# Spelled with character classes, which the pattern itself does not match, so this file passes its own check.
PRIVATE = re.compile(rb"(?i)sdv[-_]internal[-_]refs|claude[-_ ]?cowork|endpoints\.md")

# The one file that must carry a variant of the name: the leak gate's own test samples.
ALLOWED = {"tests/codegen/test_docs_polish.py"}


def scan(paths: Iterable[str], root: Path = ROOT) -> list[str]:
    """``path:line: match`` for every hit in the given repo-relative paths (binary and missing files skipped)."""
    hits = []
    for rel in paths:
        rel = rel.replace("\\", "/")
        if rel in ALLOWED:
            continue
        path = root / rel
        if not path.is_file():  # deleted in the working tree, or a submodule
            continue
        data = path.read_bytes()
        if b"\0" in data[:8192]:  # binary
            continue
        for m in PRIVATE.finditer(data):
            line = data.count(b"\n", 0, m.start()) + 1
            hits.append(f"{rel}:{line}: {m.group().decode('utf-8', 'replace')}")
    return hits


def main(argv: list[str]) -> int:
    hits = scan(argv)
    if hits:
        print("state the fact or a public source instead:\n" + "\n".join(hits))
    return 1 if hits else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
