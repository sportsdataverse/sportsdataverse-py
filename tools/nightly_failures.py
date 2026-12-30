"""Summarize pytest's lastfailed cache from a fresh nightly checkout."""

import json
import re
import sys
from pathlib import Path


def failed_nodes(path: Path) -> str:
    """Keep only test names, never parameters, tracebacks or arbitrary issue markup."""
    if not path.is_file():
        return ""
    nodes: dict[str, None] = {}
    failures = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(failures, dict):
        raise ValueError("Expected a pytest lastfailed mapping")
    for node, failed in failures.items():
        if failed is not True:
            continue
        name = node.partition("[")[0]
        if re.fullmatch(r"tests/[A-Za-z0-9_./:-]{1,240}", name):
            nodes[name] = None
            if len(nodes) == 10:
                break
    return "|".join(nodes)


if __name__ == "__main__":
    print("nodes=" + failed_nodes(Path(sys.argv[1])))
