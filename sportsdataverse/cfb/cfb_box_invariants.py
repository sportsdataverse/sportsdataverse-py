"""Sanity checks over the drive-summary and situational-stats aggregates.

The two builders slice one plays frame many ways, and every slice must agree
with every other about the counts it shares -- a fumble can be lost only if it
happened, a red-zone trip is also a scoring-opportunity trip, the unit split
of a penalty count must sum back to the count. These are the identities a
reader would notice if they broke, so they are checked as data, not assumed.

``check_box_invariants`` returns the violations as strings; an empty list is
a clean bill. It never raises, so a validation harness can report every
failure in one pass rather than the first.
"""

from __future__ import annotations

from collections.abc import Iterable
from math import isfinite
from typing import NamedTuple

__all__ = ["check_box_invariants"]

_RATES = ("success_rate", "explosive_rate")
_ST_PHASES = ("kickoff", "kickoff_return", "punt", "punt_return", "fg_xp")


class _Violation(NamedTuple):
    """Separate the offending aggregate path from the explanation until public formatting."""

    path: str
    detail: str


def _grp_ok(name: str, g: dict) -> Iterable[_Violation]:
    """A ``_grp``-shaped node: counts non-negative, rates inside [0, 1], null only when empty."""
    if not isinstance(g, dict) or "plays" not in g:
        return
    plays = g["plays"]
    if not isinstance(plays, int) or isinstance(plays, bool):
        yield _Violation(name, f"invalid plays {plays}")
        return
    if plays < 0:
        yield _Violation(name, f"plays {plays} < 0")
        return
    for r in _RATES:
        v = g.get(r)
        if plays == 0 and v is not None:
            yield _Violation(name, f"{r} is {v} on an empty slice")
        if v is not None and not (0.0 <= v <= 1.0):
            yield _Violation(name, f"{r} {v} outside [0, 1]")
    if "epa_play" in g or "epa_total" in g:
        yield from _epa_checks(name, plays, g.get("epa_play"), g.get("epa_total"))


def _epa_checks(name: str, plays: int, mean: float | None, total: float | None) -> Iterable[_Violation]:
    """Only a populated slice has a denominator. Zero EPA is a valid observation."""
    if plays == 0:
        if mean is not None or total != 0:
            yield _Violation(name, f"empty slice has epa_play {mean}, epa_total {total}")
    elif (
        not isinstance(mean, (int, float))
        or not isinstance(total, (int, float))
        or not isfinite(mean)
        or not isfinite(total)
    ):
        yield _Violation(name, f"missing or nonfinite EPA for {plays} plays: epa_play {mean}, epa_total {total}")
    elif abs(total - mean * plays) > 0.05 * plays + 0.05:
        yield _Violation(name, f"epa_total {total} != epa_play {mean} x {plays}")


def _walk_grps(prefix: str, node: object) -> Iterable[_Violation]:
    if isinstance(node, dict):
        yield from _grp_ok(prefix, node)
        for k, v in node.items():
            yield from _walk_grps(f"{prefix}.{k}", v)


def _unit_sums(name: str, node: dict, key: str, total: int | None) -> Iterable[_Violation]:
    """offense + defense + special_teams == total, and the phases sum to special_teams."""
    st = node.get("special_teams") or {}
    parts = [node.get("offense", {}).get(key, 0), node.get("defense", {}).get(key, 0), st.get(key, 0)]
    if total is not None and sum(parts) != total:
        yield _Violation(f"{name}.by_unit", f"offense+defense+special_teams {key} = {sum(parts)} != {total}")
    phases = sum((st.get(ph) or {}).get(key, 0) for ph in _ST_PHASES)
    if phases != st.get(key, 0):
        yield _Violation(f"{name}.by_unit.special_teams", f"phases sum {phases} != {st.get(key, 0)}")


def _drive_counts(prefix: str, team: dict) -> Iterable[_Violation]:
    n = team.get("total_drives", 0)
    for k in (
        "scoring_drives",
        "td_drives",
        "long_drives_70yds",
        "long_drives_10plays",
        "drives_over_5min",
        "drives_under_1min",
        "drives_under_2min",
        "three_and_outs",
    ):
        if team.get(k, 0) > n:
            yield _Violation(prefix, f"{k} {team[k]} > total_drives {n}")
    if team.get("td_drives", 0) > team.get("scoring_drives", 0):
        yield _Violation(prefix, "td_drives > scoring_drives")
    if team.get("drives_under_1min", 0) > team.get("drives_under_2min", 0):
        yield _Violation(prefix, "drives_under_1min > drives_under_2min")
    if team.get("scoring_drives_under_2min", 0) > min(team.get("drives_under_2min", 0), team.get("scoring_drives", 0)):
        yield _Violation(prefix, "scoring_drives_under_2min exceeds its parents")
    for k in ("third_downs", "fourth_downs"):
        c = team.get(k) or {}
        if c.get("made", 0) > c.get("att", 0):
            yield _Violation(prefix, f"{k} made > att")


def _turnovers(prefix: str, team: dict) -> Iterable[_Violation]:
    tos = team.get("turnovers") or {}
    if tos.get("fumbles_lost", 0) > tos.get("fumbles", 0):
        yield _Violation(f"{prefix}.turnovers", "fumbles_lost > fumbles")
    if "by_unit" in tos:
        yield from _unit_sums(f"{prefix}.turnovers", tos["by_unit"], "n", None)
        for unit in ("offense", "defense"):
            leaf = tos["by_unit"].get(unit) or {}
            if leaf.get("interceptions", 0) + leaf.get("fumbles_lost", 0) > leaf.get("n", 0):
                yield _Violation(f"{prefix}.turnovers.by_unit.{unit}", "int + fumbles_lost > n")


def _penalties(prefix: str, team: dict) -> Iterable[_Violation]:
    pens = team.get("penalties_situational") or {}
    if "by_unit" in pens:
        yield from _unit_sums(f"{prefix}.penalties", pens["by_unit"], "n", pens.get("accepted"))
        for unit, leaf in _leaves(pens["by_unit"]):
            if leaf.get("auto_first", 0) > leaf.get("n", 0):
                yield _Violation(f"{prefix}.penalties.by_unit.{unit}", "auto_first > n")


def _red_zone(prefix: str, team: dict) -> Iterable[_Violation]:
    rz = team.get("red_zone") or {}
    if rz.get("td_trips", 0) + rz.get("fg_trips", 0) > rz.get("trips", 0):
        yield _Violation(f"{prefix}.red_zone", "td_trips + fg_trips > trips")
    fin = team.get("finishing_drives") or {}
    if rz.get("trips", 0) > fin.get("trips", 0):
        yield _Violation(prefix, f"red_zone.trips {rz.get('trips')} > finishing_drives.trips {fin.get('trips')}")


def _downs(prefix: str, team: dict) -> Iterable[_Violation]:
    for dn, d in (team.get("downs") or {}).items():
        conv = d.get("conversions")
        if conv and conv.get("made", 0) > conv.get("att", 0):
            yield _Violation(f"{prefix}.downs.{dn}", "conversions made > att")
        bd = d.get("by_distance")
        if conv and bd and sum(b.get("att", 0) for b in bd.values()) != conv.get("att", 0):
            yield _Violation(f"{prefix}.downs.{dn}", "by_distance att does not sum to conversions att")
        if d.get("pass_rate") is not None and not (0.0 <= d["pass_rate"] <= 1.0):
            yield _Violation(f"{prefix}.downs.{dn}", "pass_rate outside [0, 1]")


def _rushing(prefix: str, team: dict) -> Iterable[_Violation]:
    rq = team.get("rushing_quality") or {}
    if rq.get("plays") is not None and rq.get("attempts") is not None and rq["plays"] != rq["attempts"]:
        yield _Violation(f"{prefix}.rushing_quality", f"plays {rq['plays']} != attempts {rq['attempts']}")


def _violations(drive_summary: dict | None, situational: dict | None) -> Iterable[_Violation]:
    """Keep the original team and statistic ordering for validation reports."""
    for tid, team in ((drive_summary or {}).get("teams") or {}).items():
        yield from _drive_counts(f"drives[{tid}]", team)

    for tid, team in ((situational or {}).get("teams") or {}).items():
        prefix = f"situational[{tid}]"
        yield from _walk_grps(prefix, team)
        yield from _turnovers(prefix, team)
        yield from _penalties(prefix, team)
        yield from _red_zone(prefix, team)
        yield from _downs(prefix, team)
        yield from _rushing(prefix, team)


def check_box_invariants(drive_summary: dict | None = None, situational: dict | None = None) -> list[str]:
    """Every identity the two aggregates must satisfy; violations as strings.

    Args:
        drive_summary: the dict from :func:`create_drive_summary`, or None.
        situational: the dict from :func:`create_situational_stats`, or None.

    Returns:
        list[str]: one line per violation, ``[]`` when everything holds.

    Example:
        Assert a processed game is internally consistent::

            assert check_box_invariants(summary, stats) == []
    """
    return [f"{v.path}: {v.detail}" for v in _violations(drive_summary, situational)]


def _leaves(by_unit: dict) -> Iterable[tuple[str, dict]]:
    yield "offense", by_unit.get("offense") or {}
    yield "defense", by_unit.get("defense") or {}
    st = by_unit.get("special_teams") or {}
    yield "special_teams", st
    for ph in _ST_PHASES:
        yield f"special_teams.{ph}", st.get(ph) or {}
