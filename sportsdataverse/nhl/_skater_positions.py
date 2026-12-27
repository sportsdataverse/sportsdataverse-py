"""The position of a skater the rosters leave out, read off who they play with at five a side.

A line is three forwards and a pair two defencemen, so every table of lines needs everybody's position. Taking an
unlisted skater for a forward, as those tables once did, turns a defenceman's shifts into four forwards and one
defenceman, which is no line and no pair: their team-mates lost the time too, without a word.
"""

from __future__ import annotations

import warnings
from collections.abc import Iterable, Mapping, Sequence

__all__: list[str] = []

Five = tuple[Sequence[int], float]


def _votes(pos: Mapping[int, str], fives: Iterable[Five]) -> dict[int, dict[str, float]]:
    """Seconds that say each unlisted skater is a forward or a defenceman: the other four are listed and lack one."""
    votes: dict[int, dict[str, float]] = {}
    for ids, seconds in fives:
        unlisted = [i for i in ids if i not in pos]
        if seconds <= 0 or len(ids) != 5 or len(unlisted) != 1:
            continue
        others = sorted(pos[i] for i in ids if i in pos)
        missing = {"DFFF": "D", "DDFF": "F"}.get("".join(others))
        if missing:
            slot = votes.setdefault(unlisted[0], {"D": 0.0, "F": 0.0})
            slot[missing] += seconds
    return votes


def _with_unlisted(pos: Mapping[int, str], fives: Iterable[Five], table: str) -> dict[int, str]:
    """``pos`` with every skater of ``fives`` in it, and a warning that names the ones it had to add.

    Args:
        pos: ``F``, ``D`` or ``G`` by player id.
        fives: one side's skaters and the seconds they played together at 5v5; 0 seconds only says they played.
        table: the public function the warning names.

    Returns:
        ``pos`` and, for each skater it lacks, the position most of their seconds point to; a forward when none do.
    """
    out = dict(pos)
    left = [(ids, seconds) for ids, seconds in fives if any(i not in out for i in ids)]
    unlisted = sorted({i for ids, _ in left for i in ids if i not in out})
    if not unlisted:
        return out
    while votes := _votes(out, left):  # one skater placed can settle the next, who played beside them
        out.update({i: "D" if v["D"] > v["F"] else "F" for i, v in votes.items()})
    placed = ", ".join(f"{i} ({out[i]})" if i in out else f"{i} (unknown, read as F)" for i in unlisted[:10])
    more = f" and {len(unlisted) - 10} more" if len(unlisted) > 10 else ""
    warnings.warn(
        f"{table}: {len(unlisted)} skater(s) have no position in the rosters given. Read from who they played "
        f"with: {placed}{more}. Pass rosters that list them to be sure.",
        UserWarning,
        stacklevel=3,
    )
    return {**dict.fromkeys(unlisted, "F"), **out}
