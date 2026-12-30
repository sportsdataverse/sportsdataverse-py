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
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from tempfile import NamedTemporaryFile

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
    return [f"{'/'.join(keys)}: {detail}" for keys, detail in _changes(old, new, worse, path)]


def _changes(old: dict, new: dict, worse: Worse, path: tuple[str, ...]) -> Iterator[tuple[tuple[str, ...], str]]:
    for key, ov in old.items():
        here = (*path, key)
        nv = new.get(key)
        if isinstance(ov, dict):
            yield from _changes(ov, nv if isinstance(nv, dict) else {}, worse, here)
        elif _number(ov):
            if nv is None:
                yield here, f"{ov} -> removed"
            elif not _number(nv) or (isinstance(nv, float) and not math.isfinite(nv)):
                yield here, f"{ov} -> {nv!r}"
            elif (path == ("games",) and nv < ov) or worse(here, ov, nv):
                yield here, f"{ov} -> {nv}"


def _validate(data: dict) -> None:
    if not isinstance(data, dict) or not data:
        raise ValueError("expected a nonempty baseline object")
    if "tolerance_pp" in data:
        tol = data["tolerance_pp"]
        if not _number(tol) or tol < 0:
            raise ValueError("invalid tolerance_pp")
    if "ceilings" in data and "dataset" in data and "games" not in data:
        raise ValueError("missing season game counts")
    if "games" in data:
        games = data["games"]
        if not isinstance(games, dict) or any(
            not isinstance(n, int) or isinstance(n, bool) or n <= 0 for n in games.values()
        ):
            raise ValueError("invalid season game count")
        ceilings = data.get("ceilings", {})
        if not games or not isinstance(ceilings, dict):
            raise ValueError("missing games or invalid ceilings")
        for counts in ceilings.values():
            if not isinstance(counts, dict) or not counts.keys() <= games.keys():
                raise ValueError("ceiling without a season game count")


def _finite(text: str) -> float:
    number = float(text)
    if not math.isfinite(number):
        raise ValueError("nonfinite committed baseline")
    return number


def _unique(pairs: list[tuple[str, object]]) -> dict:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate baseline key")
    return obj


def _replace(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fh = NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", newline="\n", delete=False)
    temp = Path(fh.name)
    try:
        with fh:
            fh.write(text)
        if path.exists():
            temp.chmod(path.stat().st_mode)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def write_guarded(path: Path, payload: dict, worse: Worse, *, accept_worse: bool | Iterable[str]) -> int:
    """Write ``payload`` as the committed JSON unless it makes a value worse.

    Every worsened value is printed, accepted or not. Approval applies to
    metric changes only. Invalid JSON, identity changes and unusable season
    denominators always block replacement.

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
    try:
        _validate(payload)
        text = json.dumps(payload, indent=1, sort_keys=True, allow_nan=False) + "\n"
        if path.exists():
            old = json.loads(
                path.read_text(encoding="utf-8"), object_pairs_hook=_unique, parse_constant=_finite, parse_float=_finite
            )
            _validate(old)
            for field in ("dataset", "source", "repo"):
                if field in old and old[field] != payload.get(field):
                    raise ValueError(f"changed or missing {field}")
            if "games" in old and "games" not in payload:
                raise ValueError("missing season game counts")
            if isinstance(accept_worse, str):
                accept_worse = (accept_worse,)
            scopes = (
                []
                if isinstance(accept_worse, bool)
                else [tuple(p.strip("/").split("/")) for p in accept_worse if p.strip("/")]
            )
            refused = 0
            for keys, detail in _changes(old, payload, worse, ()):
                accepted = accept_worse is True or any(keys[: len(scope)] == scope for scope in scopes)
                print(f"  {'accepted' if accepted else 'REFUSED'}: {'/'.join(keys)}: {detail}")
                refused += not accepted
            if refused:
                print(f"refusing to write {path}: {refused} value(s) got worse or were removed")
                print("explain each one, then rerun with --accept-worse (all) or --accept-worse=PATH[,PATH]")
                return 3
    except (TypeError, ValueError) as exc:
        print(f"refusing to write {path}: {exc}")
        return 3
    _replace(path, text)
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
    """Lower rates and wider tolerance bands weaken the check."""
    if path == ("tolerance_pp",):
        return new > old
    return len(path) > 1 and new < old
