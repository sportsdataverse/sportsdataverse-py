"""Summarize pytest's lastfailed cache from a fresh nightly checkout."""

import json
import re
import sys
from pathlib import Path


def failed_nodes(path: Path) -> str:
    """Keep only test names, never parameters, tracebacks or arbitrary issue markup."""
    if not path.is_file():
        return ""
    nodes = {}
    for node in json.loads(path.read_text(encoding="utf-8")):
        name = node.partition("[")[0]
        if re.fullmatch(r"tests/[A-Za-z0-9_./:-]{1,240}", name):
            nodes[name] = None
            if len(nodes) == 10:
                break
    return "|".join(nodes)


if __name__ == "__main__":
    print("nodes=" + failed_nodes(Path(sys.argv[1])))
