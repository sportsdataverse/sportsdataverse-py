"""Plan where generated Python modules belong, independently of rendering and disk writes.

Plans pair each destination with its source. The CLI writes these pairs directly
or stages them by basename for Ruff before comparing to the same destinations.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path


def for_check(outputs: Mapping[Path, str]) -> tuple[dict[str, str], dict[str, Path]]:
    """Split a plan into the two basename-keyed inputs to the staging check."""
    live = {p.name: p for p in outputs}
    if len(live) != len(outputs):
        raise ValueError("output basenames must be unique within a staging check")
    return {name: outputs[path] for name, path in live.items()}, live


def loaders(root: Path, sources: Mapping[str, str]) -> dict[Path, str]:
    """Loader package names are the release manifest's league keys."""
    return {root / league / f"{league}_loaders.py": src for league, src in sources.items()}


def espn(root: Path, sources: Mapping[str, str], groups: Mapping[str, str]) -> dict[Path, str]:
    """An ESPN extension can live under a sport group or directly under the package."""
    outputs = {}
    for name, src in sources.items():
        prefix = name.removesuffix("_espn_ext.py")
        outputs[root / groups.get(prefix, "") / prefix / name] = src
    return outputs


def flat_destination(
    root: Path, prefix: str, module: str, nested_homes: Mapping[str, str], groups: Mapping[str, str]
) -> Path:
    """Explicit package homes take precedence over a sport group from leagues.yaml."""
    if prefix in nested_homes:
        return root.joinpath(*nested_homes[prefix].split("."), f"{module}.py")
    return root / groups.get(prefix, "") / prefix / f"{module}.py"


def container_groups(
    groups: Mapping[str, str], hockeytech: Iterable[str], nested_homes: Mapping[str, str]
) -> dict[str, list[str]]:
    """Direct child packages each sport container re-exports, sorted and unique."""
    children: dict[str, set[str]] = {}
    for prefix, group in groups.items():
        if group:
            children.setdefault(group, set()).add(prefix)
    # HockeyTech packages have no leagues.yaml entry.
    for league in hockeytech:
        children.setdefault("hockey", set()).add(league)
    # Use package names (e.g. del_ for DEL). In a.b.home, a imports b and b imports home.
    for home in nested_homes.values():
        container, child = home.split(".")[:2]
        children.setdefault(container, set()).add(child)
    return {group: sorted(names) for group, names in children.items()}
