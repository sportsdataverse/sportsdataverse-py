"""Grade measured box-parity rates against committed per-season floors, and refresh them.

Shared by the box-parity checks that grade Game on Paper's displayed box against a
reference (``boxscore_parity_nfl``, ``boxscore_parity_bball``). Each check measures a
frame of ``reference``, ``stat``, ``season``, ``n``, ``exact_pct`` and ``joined_pct``
rows; :func:`grade` turns it into findings against
``parity_floors/<dataset>.json`` and :func:`refresh` rewrites that file through the
refresh guard.

Besides the WARNs, :func:`grade` emits one INFO finding per (reference, stat,
metric) gate with the worst graded season's rate (``actual``), its floor
(``expected``) and the tolerance (``locator["tolerance_pp"]``). The cron's
platform ingest turns those into ``gates[]`` entries named ``reference:stat`` (and
``reference:stat:joined``).
"""

from __future__ import annotations

import math
from pathlib import Path

import polars as pl

from sportsdataverse.validation.findings import Finding, Severity
from tools.validation.checks._refresh_guard import lower_is_worse, write_guarded

#: metric name in the floors file -> rate column of the measured frame
METRICS = {"exact": "exact_pct", "joined": "joined_pct"}


def grade(
    check: str,
    dataset: str,
    domain: str,
    seasons: set[str],
    floors: dict,
    measured: pl.DataFrame,
    tol: float,
    *,
    z: float = 0.0,
    noisy: frozenset[str] = frozenset(),
) -> list[Finding]:
    """Findings for every floored (reference, stat, season) of ``seasons``.

    Args:
        check: Check name recorded on each finding.
        dataset: Dataset name recorded on each finding.
        domain: Domain recorded on each finding.
        seasons: The seasons of the frame under validation (strings).
        floors: The committed floors payload (``{"exact": {ref: {stat: {season: pct}}}, "joined": ...}``).
        measured: ``reference``, ``stat``, ``season``, ``n``, ``exact_pct``, ``joined_pct``.
        tol: Percentage points a rate may sit below its floor.
        z: In the ``noisy`` seasons only, widen ``tol`` to ``z`` standard errors of the rate where
            that is larger: ``100 * sqrt(p (1 - p) / n)`` with ``p`` the floor and ``n`` the rate's
            rows, so a sampled season still growing between runs cannot fire on sampling noise.
        noisy: The seasons (strings) whose graded set still grows: in progress and sampled. Every
            other season grades the same rows each run and keeps the plain ``tol``.

    Returns:
        A WARN per rate below its floor minus the tolerance or not measured, per floor season
        inside the frame's span with no rows, and per frame season without a floor; one
        INFO gate per (reference, stat, metric) graded.
    """

    def finding(severity: Severity, message: str, **kw: object) -> Finding:
        return Finding(check, severity, domain, dataset, message, **kw)

    got = {(r["reference"], r["stat"], str(r["season"])): r for r in measured.to_dicts()}
    findings: list[Finding] = []
    floored = {s for m in METRICS for st in floors.get(m, {}).values() for by in st.values() for s in by}
    first = min(int(s) for s in seasons)
    # A floor season inside the frame's span but absent from it (its file vanished)
    # would otherwise go ungraded without a word; so would a season with no floors.
    for season in sorted(s for s in floored - seasons if int(s) >= first):
        findings.append(
            finding(
                Severity.WARN,
                f"GoP box parity not graded in {season}: the season has floors but no rows",
                locator={"season": int(season)},
                needs_judgment=True,
            )
        )
    for season in sorted(seasons - floored):
        findings.append(
            finding(
                Severity.WARN,
                f"GoP box parity not graded in {season}: no floors for the season (measure them with --refresh)",
                locator={"season": int(season)},
                needs_judgment=True,
            )
        )
    for metric, col in METRICS.items():
        for ref, stats in sorted(floors.get(metric, {}).items()):
            for stat, by_season in sorted(stats.items()):
                worst = None  # (margin, season, value, floor, tolerance) of the season nearest failing
                for season, floor in sorted(by_season.items()):
                    if season not in seasons:
                        continue
                    locator = {"reference": ref, "stat": stat, "season": int(season), "metric": metric}
                    row = got.get((ref, stat, season))
                    value = None if row is None else row[col]
                    p, n = floor / 100.0, (row or {}).get("n") or 0
                    se = 100.0 * math.sqrt(p * (1.0 - p) / n) if n and season in noisy else 0.0
                    band = round(max(tol, z * se), 2)
                    margin = float("-inf") if value is None else value - (floor - band)
                    if worst is None or margin < worst[0]:
                        worst = (margin, season, value, floor, band)
                    if value is None:
                        findings.append(
                            finding(
                                Severity.WARN,
                                f"{stat!r} GoP box parity vs {ref} ({metric}) not measured in {season}: "
                                f"floor {floor:.1f}% (a source table or the join is missing)",
                                locator=locator,
                                expected=round(floor, 2),
                                needs_judgment=True,
                            )
                        )
                    elif value < floor - band:
                        findings.append(
                            finding(
                                Severity.WARN,
                                f"{stat!r} GoP box parity vs {ref} ({metric}) regressed in {season}: "
                                f"{value:.1f}% vs floor {floor:.1f}% (tolerance {band}pp, n={row['n']:,})",
                                locator=locator,
                                expected=round(floor, 2),
                                actual=round(value, 2),
                                metric=round(value - floor, 2),
                                needs_judgment=True,
                            )
                        )
                if worst is None:
                    continue
                _, season, value, floor, band = worst
                gate = f"{ref}:{stat}" + ("" if metric == "exact" else f":{metric}")
                findings.append(
                    finding(
                        Severity.INFO,
                        f"gate {gate}: worst graded season {season} at "
                        + ("not measured" if value is None else f"{value:.2f}%")
                        + f" vs floor {floor:.2f}% (tolerance {band}pp)",
                        locator={
                            "gate": gate,
                            "reference": ref,
                            "stat": stat,
                            "metric": metric,
                            "season": int(season),
                            "tolerance_pp": band,
                        },
                        expected=round(floor, 2),
                        actual=None if value is None else round(value, 2),
                        metric=None if value is None else round(value - floor, 2),
                    )
                )
    return findings


def refresh(
    dataset: str,
    measured: pl.DataFrame,
    path: Path,
    tol: float,
    *,
    accept_worse: bool | tuple[str, ...] = False,
    extra: dict | None = None,
) -> int:
    """Write the measured rates as ``path``'s floors, through the refresh guard.

    Args:
        dataset: Dataset name stored in the payload.
        measured: ``reference``, ``stat``, ``season``, ``exact_pct``, ``joined_pct`` rows.
        path: The committed floors JSON.
        tol: The tolerance; a rate below it is printed (a finding) and not written.
        accept_worse: See :func:`~tools.validation.checks._refresh_guard.write_guarded`.
        extra: More top-level keys for the payload (how the rates were measured).

    Returns:
        0 when written, 2 when nothing was measured, 3 when the guard refused.
    """
    if measured.is_empty():
        print("nothing measured: are the source tables under the data root?")
        return 2
    payload: dict[str, object] = {"dataset": dataset, "tolerance_pp": tol, **(extra or {})}
    unfireable = []
    for metric, col in METRICS.items():
        floors: dict[str, dict[str, dict[str, float]]] = {}
        for row in measured.to_dicts():
            if row[col] is None:
                continue
            # A floor inside the tolerance band can never fire: leave it out and
            # say so, rather than commit a near-zero rate as the passing level.
            if row[col] < tol:
                unfireable.append(f"{metric}/{row['reference']}/{row['stat']}/{row['season']}: {row[col]:.2f}")
                continue
            floors.setdefault(row["reference"], {}).setdefault(row["stat"], {})[str(row["season"])] = round(row[col], 2)
        payload[metric] = floors
    if unfireable:
        print(f"{len(unfireable)} rate(s) below the tolerance, not written as floors (each is a finding):")
        print("\n".join(f"  {u}" for u in unfireable))
    if rc := write_guarded(path, payload, lower_is_worse, accept_worse=accept_worse):
        return rc
    print(f"wrote {path}: {measured.height} (reference, stat, season) rows")
    return 0
