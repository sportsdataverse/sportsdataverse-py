"""Refresh the inventory beside the dated maintainability review.

Run python -m tools.maintainer_inventory [--check] from the repository root.
"""

from __future__ import annotations

import argparse
import difflib
import json
from collections import Counter
from pathlib import Path

from tools.quality_scoreboard import handwritten_files, mypy_targets, projected_scoreboard

ROOT = Path(__file__).resolve().parents[1]
GUIDE = ROOT / "docs/architecture/maintainability.md"
START = "<!-- BEGIN generated module inventory -->"
END = "<!-- END generated module inventory -->"


def _area(path: str) -> str:
    parts = Path(path).parts
    return parts[1] if len(parts) > 2 else "package root"


def _targets(root: Path) -> list[str]:
    """Guide-only runs must reject duplicate paths just like the protected projection."""
    paths = mypy_targets(root)
    if len(paths) != len(set(paths)):
        raise ValueError("duplicate mypy target")
    return paths


def check_wheel_modules(site: Path, files: set[str]) -> None:
    """Require the exact paths counted by the guide, including package initializers."""
    package = (site / "sportsdataverse").resolve()
    missing = sorted(
        name for name in files if not (site / name).is_file() or not (site / name).resolve().is_relative_to(package)
    )
    if missing:
        raise RuntimeError(f"Handwritten modules missing from {site}: {', '.join(missing)}")


def render(root: Path) -> str:
    files = set(handwritten_files(root))
    targets = set(_targets(root))
    return _render(files, targets)


def _render(files: set[str], targets: set[str]) -> str:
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


def projection(root: Path, *, check: bool) -> dict[Path, tuple[str, str]]:
    """Build both files from the same inventory before writing either one."""
    files = set(handwritten_files(root))
    configured = _targets(root)
    guide = root / GUIDE.relative_to(ROOT)
    original = guide.read_text(encoding="utf-8")
    updated = update(original, _render(files, set(configured)))
    board = root / "baseline/scoreboard-devel.json"
    baseline = board.read_text(encoding="utf-8")
    # Only the separate replacement procedure can authorize moves. The inventory
    # contract still checks the mapping and floors when a move is in progress.
    if check and json.loads(baseline)["details"].get("mypy_target_replacements"):
        return {guide: (original, updated)}
    protected = projected_scoreboard(root, baseline, configured, files)
    return {guide: (original, updated), board: (baseline, protected)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="show the proposed inventory diff without writing")
    mode.add_argument("--sync", action="store_true", help="refresh the guide and protect additive mypy changes")
    mode.add_argument("--wheel", type=Path, help="verify the source inventory against a wheel installation")
    args = parser.parse_args()
    if args.wheel:
        files = set(handwritten_files(ROOT))
        check_wheel_modules(args.wheel, files)
        print(f"Verified {len(files)} handwritten paths in the installed package")
        return 0
    if args.sync or args.check:
        try:
            changes = projection(ROOT, check=args.check)
        except ValueError as exc:
            parser.error(str(exc))
    else:
        text = GUIDE.read_text(encoding="utf-8")
        changes = {GUIDE: (text, update(text, render(ROOT)))}
    stale = False
    for path, (original, current) in changes.items():
        if original == current:
            continue
        if args.check:
            name = path.relative_to(ROOT).as_posix()
            print(
                "".join(
                    difflib.unified_diff(original.splitlines(True), current.splitlines(True), "a/" + name, "b/" + name)
                )
            )
            stale = True
        else:
            path.write_text(current, encoding="utf-8", newline="\n")
    if stale:
        print("Review python -m tools.maintainer_inventory --sync for additive changes.")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
