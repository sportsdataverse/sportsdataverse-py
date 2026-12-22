"""Refresh the inventory beside the dated maintainability review.

Run python -m tools.maintainer_inventory [--check] from the repository root.
"""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path

from tools.quality_scoreboard import handwritten_files, mypy_targets

ROOT = Path(__file__).resolve().parents[1]
GUIDE = ROOT / "docs/architecture/maintainability.md"
START = "<!-- BEGIN generated module inventory -->"
END = "<!-- END generated module inventory -->"


def _area(path: str) -> str:
    parts = Path(path).parts
    return parts[1] if len(parts) > 2 else "package root"


def render(root: Path) -> str:
    files = set(handwritten_files(root))
    targets = set(mypy_targets(root))
    missing = files - targets
    totals = Counter(map(_area, files))
    gaps = Counter(map(_area, missing))
    rows = [
        START,
        "",
        f"**{len(files & targets):,} of {len(files):,} handwritten modules** are checked by mypy.",
        f"The full gate includes {len(targets):,} paths across the library and tooling.",
        "",
        "| Package area | Checked | Handwritten |",
        "| --- | ---: | ---: |",
    ]
    for area, total in sorted(totals.items()):
        rows.append(f"| `{area}` | {total - gaps[area]} | {total} |")
    rows.append("")
    if missing:
        rows.append("**Outside the handwritten gate**")
        rows.append("")
        rows.extend(f"- [`{name}`](../../{name})" for name in sorted(missing))
    else:
        rows.append("Every handwritten module is in the gate.")
    rows.extend(["", END])
    return "\n".join(rows)


def update(text: str, content: str) -> str:
    if text.count(START) != 1 or text.count(END) != 1 or text.index(END) < text.index(START):
        raise ValueError("expected one ordered pair of inventory markers")
    return text[: text.index(START)] + content + text[text.index(END) + len(END) :]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    original = GUIDE.read_text(encoding="utf-8")
    current = update(original, render(ROOT))
    if current == original:
        return 0
    if args.check:
        print("Run python -m tools.maintainer_inventory to refresh the module inventory")
        return 1
    GUIDE.write_text(current, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
