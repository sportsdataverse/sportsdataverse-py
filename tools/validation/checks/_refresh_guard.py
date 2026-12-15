"""Refreshes never lower a committed floor (or raise a ceiling) silently.

Every ``--refresh`` re-measures from today's data and would overwrite each
committed value with it, so a regression inside the tolerance band, or a value
held on purpose (``pbp_integrity``'s ``down_skips`` ceilings), would vanish on
the next refresh. :func:`write_guarded` compares the new payload with the
committed file and refuses to write while any value got worse or disappeared,
until the caller passes ``accept_worse`` -- after explaining each one.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

#: ``worse(path, old, new)``: True when ``new`` is worse than ``old`` at ``path``.
Worse = Callable[[tuple[str, ...], float, float], bool]


def _number(v: object) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def changes_for_the_worse(old: dict, new: dict, worse: Worse, path: tuple[str, ...] = ()) -> list[str]:
    """Every numeric leaf of ``old`` that ``new`` made worse or dropped.

    Args:
        old: The committed payload.
        new: The payload about to be written.
        worse: Comparator for a leaf present in both.
        path: Key path so far (recursion).

    Returns:
        One ``"a/b/c: old -> new"`` line per worsened or removed leaf.
    """
    out: list[str] = []
    for key, ov in old.items():
        here = (*path, key)
        nv = new.get(key) if isinstance(new, dict) else None
        if isinstance(ov, dict):
            out += changes_for_the_worse(ov, nv if isinstance(nv, dict) else {}, worse, here)
        elif _number(ov) and nv is None:
            out.append(f"{'/'.join(here)}: {ov} -> removed")
        elif _number(ov) and _number(nv) and worse(here, ov, nv):
            out.append(f"{'/'.join(here)}: {ov} -> {nv}")
    return out


def write_guarded(path: Path, payload: dict, worse: Worse, *, accept_worse: bool) -> int:
    """Write ``payload`` as the committed JSON unless it makes a value worse.

    Args:
        path: The committed floors / ceilings file.
        payload: The new contents.
        worse: Comparator, see :data:`Worse`.
        accept_worse: Write even when values got worse (each must be explained
            in the commit that lands the file).

    Returns:
        0 when written, 3 when refused (the worsened values are printed).
    """
    if path.exists() and not accept_worse:
        bad = changes_for_the_worse(json.loads(path.read_text(encoding="utf-8")), payload, worse)
        if bad:
            print(f"refusing to write {path}: {len(bad)} value(s) got worse or were removed")
            print("\n".join(f"  {line}" for line in bad[:60]))
            print("explain each one, then rerun with --accept-worse")
            return 3
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        json.dump(payload, fh, indent=1, sort_keys=True)
        fh.write("\n")
    return 0


def lower_is_worse(path: tuple[str, ...], old: float, new: float) -> bool:
    """Comparator for rate floors (higher is better); ``tolerance_pp`` is not a floor."""
    return len(path) > 1 and new < old
