"""Grade measured box-parity rates against committed per-season floors, and refresh them.

Shared by the box-parity checks that grade Game on Paper's displayed box against a
reference (``boxscore_parity_nfl``, ``boxscore_parity_bball``). Each check measures a
frame of ``reference``, ``stat``, ``season``, ``n`` (the exact rate's rows),
``exact_pct``, ``joined_n`` (the joined rate's denominator: GoP's team-games for NFL, ESPN's
sampled rows for basketball) and ``joined_pct``;
:func:`grade` turns it into findings against ``parity_floors/<dataset>.json`` and
:func:`refresh` rewrites that file through the refresh guard, storing each floor's
rows under ``n`` beside it.

Tolerance. A rate may sit ``tol`` points under its floor. When the rows behind it
grew since the floor was measured (a season still in progress),
the rate also moves by chance, and a check may widen the band to ``z`` standard
errors of that move. The floor's rows are the first ``n_f`` of the ``n`` graded now
(a season only adds games; the sample is fixed by game id), so with ``p`` the
floor's rate and the rows independent Bernoulli(p)::

    Var(rate_now - rate_floor) = p(1-p)/n + p(1-p)/n_f - 2 Cov
    Cov(rate_now, rate_floor)  = n_f * p(1-p) / (n * n_f) = p(1-p)/n
    Var(rate_now - rate_floor) = p(1-p) * (1/n_f - 1/n)

so the band is ``max(tol, z * 100 * sqrt(p(1-p) * (1/n_f - 1/n)))`` when the
season grew (``n > n_f``). When ``n`` equals ``n_f`` the same rows are graded and
the band is exactly ``tol``; so it is when the floors file stores no ``n``. Rows
never leave a season, so ``n < n_f`` is a defect (a release dropped games or a join
broke): :func:`grade` WARNs "rows lost" and grades at the plain ``tol``, and
:func:`refresh` treats a smaller ``n`` as worse.

A floor that could never fire is not written. As the season grows the band tends to
``z * 100 * sqrt(p(1-p)/n_f)``; :func:`refresh` leaves out (and prints, as a
finding) every rate at or under ``max(tol, that limit)``, whose threshold could
reach zero. With ``z = 3`` that keeps every rate over 8.3% measured on 100 rows or
more, and the near-100% rates on far fewer.

Rates and thresholds compare at 0.01 points, as the platform ingest does
(``round(rate, 2) < round(floor - band, 2)`` fires).

Besides the WARNs, :func:`grade` emits one INFO finding per (reference, stat,
metric) gate with the season nearest failing: its rate (``actual``), its floor
(``expected``) and its band (``locator["tolerance_pp"]``). The cron's platform
ingest turns those into ``gates[]`` entries named ``reference:stat`` (and
``reference:stat:joined``).
"""

from __future__ import annotations

import math
from pathlib import Path

import polars as pl

from sportsdataverse.validation.findings import Finding, Severity
from tools.validation.checks._refresh_guard import lower_is_worse, write_guarded

#: metric name in the floors file -> (rate column, rows column) of the measured frame
METRICS = {"exact": ("exact_pct", "n"), "joined": ("joined_pct", "joined_n")}


def band(floor: float, n_floor: int | None, n_now: int | None, tol: float, z: float) -> float:
    """The tolerance in points for a rate graded on ``n_now`` rows against a floor measured on ``n_floor``.

    Args:
        floor: The floor, in percent.
        n_floor: Rows behind the floor (None: unknown, the plain ``tol``).
        n_now: Rows behind the rate now.
        tol: The plain tolerance in points.
        z: Standard errors of the floor-to-now move allowed (0: the plain ``tol``).

    Returns:
        ``max(tol, z * 100 * sqrt(p(1-p) * (1/n_floor - 1/n_now)))``, rounded to 0.01, when the rows
        grew (``n_now > n_floor``); ``tol`` otherwise, or when either count is unknown or zero (rows
        lost are a WARN of their own in :func:`grade`, not a wider band).
    """
    if not z or not n_floor or not n_now or n_now <= n_floor:
        return tol
    p = floor / 100.0
    return round(max(tol, z * 100.0 * math.sqrt(p * (1.0 - p) * (1.0 / n_floor - 1.0 / n_now))), 2)


def widest_band(floor: float, n_floor: int | None, tol: float, z: float) -> float:
    """The band :func:`band` tends to as a season grows without end: ``max(tol, z * 100 * sqrt(p(1-p)/n_floor))``."""
    if not z or not n_floor:
        return tol
    p = floor / 100.0
    return max(tol, z * 100.0 * math.sqrt(p * (1.0 - p) / n_floor))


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
) -> list[Finding]:
    """Findings for every floored (reference, stat, season) of ``seasons``.

    Args:
        check: Check name recorded on each finding.
        dataset: Dataset name recorded on each finding.
        domain: Domain recorded on each finding.
        seasons: The seasons of the frame under validation (strings).
        floors: The committed floors payload (``{"exact": {ref: {stat: {season: pct}}}, "joined": ...,
            "n": {"exact": {ref: {stat: {season: rows}}}, "joined": ...}}``; ``n`` optional).
        measured: ``reference``, ``stat``, ``season``, ``n``, ``exact_pct``, ``joined_n``, ``joined_pct``.
        tol: Percentage points a rate may sit below its floor on the floor's own rows.
        z: Standard errors of the floor-to-now move a rate may also sit below its floor when its
            rows grew (:func:`band`); 0 keeps ``tol`` everywhere.

    Returns:
        A WARN per rate below its floor minus its band or not measured, per rate graded on fewer
        rows than its floor's (rows lost), per floor season inside the frame's span with no rows,
        and per frame season without a floor; one INFO gate per (reference, stat, metric) graded.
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
    for metric, (col, rows) in METRICS.items():
        for ref, stats in sorted(floors.get(metric, {}).items()):
            for stat, by_season in sorted(stats.items()):
                n_floors = floors.get("n", {}).get(metric, {}).get(ref, {}).get(stat, {})
                worst = None  # (margin, season, value, floor, band) of the season nearest failing
                for season, floor in sorted(by_season.items()):
                    if season not in seasons:
                        continue
                    locator = {"reference": ref, "stat": stat, "season": int(season), "metric": metric}
                    row = got.get((ref, stat, season))
                    value = None if row is None else row[col]
                    n_floor, n_now = n_floors.get(season), None if row is None else row.get(rows)
                    width = band(floor, n_floor, n_now, tol, z)
                    if n_floor and n_now is not None and n_now < n_floor:
                        findings.append(
                            finding(
                                Severity.WARN,
                                f"{stat!r} GoP box parity vs {ref} ({metric}) lost rows in {season}: "
                                f"{n_floor:,} -> {n_now:,} (a release dropped games or a join broke)",
                                locator=locator,
                                expected=n_floor,
                                actual=n_now,
                                needs_judgment=True,
                            )
                        )
                    margin = float("-inf") if value is None else round(value, 2) - round(floor - width, 2)
                    if worst is None or margin < worst[0]:
                        worst = (margin, season, value, floor, width)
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
                    elif margin < 0:
                        findings.append(
                            finding(
                                Severity.WARN,
                                f"{stat!r} GoP box parity vs {ref} ({metric}) regressed in {season}: "
                                f"{value:.1f}% vs floor {floor:.1f}% (tolerance {width}pp, n={row[rows]:,})",
                                locator=locator,
                                expected=round(floor, 2),
                                actual=round(value, 2),
                                metric=round(value - floor, 2),
                                needs_judgment=True,
                            )
                        )
                if worst is None:
                    continue
                _, season, value, floor, width = worst
                gate = f"{ref}:{stat}" + ("" if metric == "exact" else f":{metric}")
                findings.append(
                    finding(
                        Severity.INFO,
                        f"gate {gate}: worst graded season {season} at "
                        + ("not measured" if value is None else f"{value:.2f}%")
                        + f" vs floor {floor:.2f}% (tolerance {width}pp)",
                        locator={
                            "gate": gate,
                            "reference": ref,
                            "stat": stat,
                            "metric": metric,
                            "season": int(season),
                            "tolerance_pp": width,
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
    z: float = 0.0,
    accept_worse: bool | tuple[str, ...] = False,
    extra: dict | None = None,
) -> int:
    """Write the measured rates, and the rows behind each, as ``path``'s floors through the refresh guard.

    Args:
        dataset: Dataset name stored in the payload.
        measured: ``reference``, ``stat``, ``season``, ``n``, ``exact_pct``, ``joined_pct`` (and
            ``joined_n`` when the check measures it) rows.
        path: The committed floors JSON.
        tol: The tolerance.
        z: The grade's ``z``: a rate at or under :func:`widest_band` (its threshold could reach
            zero) is printed (a finding) and not written.
        accept_worse: See :func:`~tools.validation.checks._refresh_guard.write_guarded`.
        extra: More top-level keys for the payload (how the rates were measured).

    Returns:
        0 when written, 2 when nothing was measured, 3 when the guard refused.
    """
    if measured.is_empty():
        print("nothing measured: are the source tables under the data root?")
        return 2
    payload: dict[str, object] = {"dataset": dataset, "tolerance_pp": tol, **(extra or {})}
    counts: dict[str, dict[str, dict[str, dict[str, int]]]] = {}
    unfireable = []
    for metric, (col, rows) in METRICS.items():
        floors: dict[str, dict[str, dict[str, float]]] = {}
        for row in measured.to_dicts():
            if row[col] is None:
                continue
            # A floor inside its widest band can never fire: leave it out and say
            # so, rather than commit a rate whose threshold could reach zero.
            if row[col] <= widest_band(row[col], row.get(rows), tol, z):
                unfireable.append(f"{metric}/{row['reference']}/{row['stat']}/{row['season']}: {row[col]:.2f}")
                continue
            floors.setdefault(row["reference"], {}).setdefault(row["stat"], {})[str(row["season"])] = round(row[col], 2)
            if row.get(rows) is not None:
                counts.setdefault(metric, {}).setdefault(row["reference"], {}).setdefault(row["stat"], {})[
                    str(row["season"])
                ] = int(row[rows])
        payload[metric] = floors
    payload["n"] = counts
    if unfireable:
        print(f"{len(unfireable)} rate(s) below the tolerance, not written as floors (each is a finding):")
        print("\n".join(f"  {u}" for u in unfireable))
    # a smaller n is worse too: rows never leave a season (see the module docstring)
    if rc := write_guarded(path, payload, lower_is_worse, accept_worse=accept_worse):
        return rc
    print(f"wrote {path}: {measured.height} (reference, stat, season) rows")
    return 0
