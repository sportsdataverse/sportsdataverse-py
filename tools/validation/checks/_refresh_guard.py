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
import math
from collections.abc import Callable, Iterable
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
        elif _number(ov) and (not _number(nv) or not math.isfinite(nv)):
            out.append(f"{'/'.join(here)}: {ov} -> {nv!r}")
        elif _number(ov) and _number(nv) and worse(here, ov, nv):
            out.append(f"{'/'.join(here)}: {ov} -> {nv}")
    return out


def write_guarded(path: Path, payload: dict, worse: Worse, *, accept_worse: bool | Iterable[str]) -> int:
    """Write ``payload`` as the committed JSON unless it makes a value worse.

    Every worsened value is printed, accepted or not.

    Args:
        path: The committed floors / ceilings file.
        payload: The new contents.
        worse: Comparator, see :data:`Worse`.
        accept_worse: ``True`` accepts every worsened value; an iterable of
            ``a/b/c`` path prefixes accepts only those (a held value outside
            them still blocks the write). Each accepted one must be explained
            in the commit that lands the file.

    Returns:
        0 when written, 3 when refused.
    """
    if path.exists():
        bad = changes_for_the_worse(json.loads(path.read_text(encoding="utf-8")), payload, worse)
        scopes = None if accept_worse is True else tuple(p.strip("/") for p in accept_worse or () if p.strip("/"))
        refused = [b for b in bad if scopes is not None and not _within(b.split(":")[0], scopes)]
        for line in bad:
            print(f"  {'REFUSED' if line in refused else 'accepted'}: {line}")
        if refused:
            print(f"refusing to write {path}: {len(refused)} value(s) got worse or were removed")
            print("explain each one, then rerun with --accept-worse (all) or --accept-worse=PATH[,PATH]")
            return 3
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        json.dump(payload, fh, indent=1, sort_keys=True)
        fh.write("\n")
    return 0


def _within(path: str, scopes: tuple[str, ...]) -> bool:
    """True when ``path`` is one of ``scopes`` or under one (whole segments only)."""
    return any(path == s or path.startswith(s + "/") for s in scopes)


def parse_accept(args: list[str]) -> tuple[list[str], bool | tuple[str, ...]]:
    """Split ``--accept-worse`` / ``--accept-worse=a/b,c/d`` out of ``args``.

    Args:
        args: Command-line arguments.

    Returns:
        The remaining arguments and the ``accept_worse`` value for
        :func:`write_guarded`.
    """
    accept: bool | tuple[str, ...] = False
    rest = []
    for a in args:
        if a == "--accept-worse":
            accept = True
        elif a.startswith("--accept-worse="):
            accept = tuple(x for x in a.split("=", 1)[1].split(",") if x)
        else:
            rest.append(a)
    return rest, accept


def lower_is_worse(path: tuple[str, ...], old: float, new: float) -> bool:
    """Comparator for rate floors (higher is better); ``tolerance_pp`` is not a floor."""
    return len(path) > 1 and new < old
