"""Per-season event-rate collapse.

Row-level rules check that a play is *internally* consistent. They cannot see
that an entire event type went **missing for a season** -- every surviving row
stays perfectly self-consistent, so nothing fires.

That is exactly how the 2013 sack outage hid: the published 2013 season carries
32 ``type.text == "Sack"`` plays against 3,047 in 2012 and 3,213 in 2014, and
``yds_sacked`` is 100% null. The parser is not at fault -- the 2013 feed simply
does not contain sacks, and they were not folded into rushes either
(rush-for-loss holds at 2.84/game in 2013 vs 2.86 in 2012 and 3.06 in 2014).
No row-level rule can catch an absence.

This check compares each season's per-game event rate against the **median
season** for that flag and reports the collapses. Measured over 2004-2025
(22 seasons x 12 flags = 264 season-flag cells): 2013/sack is the sole cell
below 0.5x median, at **0.015x**; the next-worst cell anywhere is 0.560x. The
floor is therefore well separated from normal era variation rather than tuned.

Findings are WARN/``needs_judgment``: a rate collapse is sometimes a genuine
rule change (kickoff rates move when touchback rules change), so it is a triage
signal, not an automatic defect.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.validation.findings import CheckContext, Finding, Severity

#: dataset -> (season column, per-season denominator key, flag columns)
RATE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "cfb_pbp": (
        "season",
        "game_id",
        (
            "rush",
            "pass",
            "completion",
            "sack",
            "int",
            "fumble_vec",
            "penalty_flag",
            "td_play",
            "kickoff_play",
            "punt_play",
            "fg_attempt",
            "safety",
        ),
    ),
}

#: Ratio-to-median below which a season's rate counts as a collapse. Measured:
#: 2013/sack = 0.015, next-worst cell = 0.560, so 0.5 separates the real outage
#: from every normal era swing without landing between two observed values.
DEFAULT_FLOOR = 0.5
_MIN_SEASONS = 3


def _valid_key(frame: pl.DataFrame, field: str, *, year: bool = False) -> pl.Expr:
    """Reject noncanonical text keys and floats that cannot identify an integer reliably."""
    x, dtype = pl.col(field), frame.schema[field]
    if dtype == pl.String:
        return x.str.contains(r"^[1-9][0-9]{3}$" if year else r"^[1-9][0-9]*$").fill_null(False)
    if not (dtype.is_integer() or dtype.is_float()):
        return pl.lit(False)
    valid = x.is_between(1000, 9999) if year else x > 0
    if dtype.is_float():
        limit = 2**24 if dtype == pl.Float32 else 2**53
        valid &= (x == x.floor()) & (x < limit)
    return valid.fill_null(False)


def _event(frame: pl.DataFrame, flag: str) -> pl.Expr | None:
    """Count booleans and exact binary numbers only. Preserve unknowns."""
    value, dtype = pl.col(flag), frame.schema[flag]
    if dtype == pl.Boolean:
        return value
    if dtype.is_integer() or dtype.is_float():
        return pl.when((value == 0) | (value == 1)).then(value == 1)
    return None


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Report seasons whose per-game event rate collapsed versus the median season.

    Skips when the dataset has no spec or season/denominator columns.
    Rate comparisons require at least ``_MIN_SEASONS`` complete seasons (a median over
    one or two seasons is not a baseline). Flags whose median rate is zero are
    skipped -- there is no meaningful ratio to take.

    Args:
        dataset: Registered dataset name.
        frame: The data frame under validation.
        ctx: Check context supplying the domain and thresholds.

    Returns:
        Warnings for excluded identifiers and incomplete event columns, plus
        collapses on measured seasons. A partially observed rate is bounded
        in its warning and cannot depress the reference median.

    Example:
        Run the check over a registered dataset::

            from tools.validation.checks import rate_anomaly
            from tools.validation.registry import resolve

            frame, ctx = resolve("cfb_pbp")
            for finding in rate_anomaly.run("cfb_pbp", frame, ctx):
                print(finding.severity.value, finding.message)

        Tighten or loosen the collapse floor per run::

            ctx = dataclasses.replace(ctx, thresholds={"season_rate_floor": 0.25})
    """
    spec = RATE_SPECS.get(dataset)
    if spec is None:
        return []
    season_col, denom_col, flags = spec
    if season_col not in frame.columns or denom_col not in frame.columns:
        return []
    usable = [f for f in flags if f in frame.columns]
    if not usable:
        return []

    findings: list[Finding] = []

    def warn(column: str, reason: str, count: int, **context: object) -> None:
        locator: dict[str, object] = {"column": column, "reason": reason}
        if "season" in context:
            locator["season"] = context["season"]
        findings.append(
            Finding(
                "rate_anomaly",
                Severity.WARN,
                ctx.domain,
                dataset,
                f"{column!r} {reason.replace('_', ' ')} ({count})"
                + (f" in {context['season']}" if "season" in context else ""),
                locator=locator,
                actual=count,
                needs_judgment=True,
                sample=[context] if context else None,
            )
        )

    keyed = frame.select(season_col, denom_col, *usable).with_columns(
        _season_ok=_valid_key(frame, season_col, year=True), _game_ok=_valid_key(frame, denom_col)
    )
    for field, check in ((season_col, "_season_ok"), (denom_col, "_game_ok")):
        if count := keyed.height - int(keyed[check].sum()):
            warn(field, "invalid_identity", count)
    clean = keyed.filter(pl.col("_season_ok") & pl.col("_game_ok"))
    if clean.is_empty():
        return findings
    shared = clean.group_by(denom_col).agg(pl.col(season_col).n_unique()).filter(pl.col(season_col) > 1)
    if shared.height:
        warn(denom_col, "multiple_seasons", shared.height)
        clean = clean.join(shared, on=denom_col, how="anti")
        if clean.is_empty():
            return findings

    aggregates = []
    for flag in usable:
        value = _event(clean, flag)
        aggregates.extend(
            [
                (value.sum() if value is not None else pl.lit(0)).alias(flag),
                (value.null_count() if value is not None else pl.len()).alias(flag + "_unknown"),
                pl.col(flag).null_count().alias(flag + "_missing"),
            ]
        )
    per_season = (
        clean.group_by(season_col)
        .agg(*aggregates, _denom=pl.col(denom_col).n_unique(), _rows=pl.len())
        .sort(season_col)
    )
    floor = ctx.thresholds.get("season_rate_floor", DEFAULT_FLOOR)
    for flag in usable:
        unknown = flag + "_unknown"
        for row in per_season.filter(pl.col(unknown) > 0).iter_rows(named=True):
            games = row["_denom"]
            missing = row[flag + "_missing"]
            bounds = {
                "season": row[season_col],
                "games": games,
                "rows": row["_rows"],
                "known_events": row[flag],
                "unknown_rows": row[unknown],
                "min_per_game": row[flag] / games,
                "max_per_game": (row[flag] + row[unknown]) / games,
            }
            if missing:
                warn(flag, "missing_flag", missing, **bounds)
            if row[unknown] > missing:
                warn(flag, "invalid_flag", row[unknown] - missing, **bounds)
        rates = per_season.filter(pl.col(unknown) == 0).select(
            season_col, "_denom", (pl.col(flag) / pl.col("_denom")).alias(flag)
        )
        if rates.height < _MIN_SEASONS:
            continue
        median = rates.get_column(flag).median()
        if not median:  # zero or null median -> no meaningful ratio
            continue
        collapsed = (
            rates.select(season_col, "_denom", flag, _ratio=pl.col(flag) / median)
            .filter(pl.col("_ratio") < floor)
            .sort("_ratio")
        )
        for row in collapsed.to_dicts():
            findings.append(
                Finding(
                    "rate_anomaly",
                    Severity.WARN,
                    ctx.domain,
                    dataset,
                    f"{flag!r} rate collapsed in {row[season_col]}: "
                    f"{row[flag]:.3f}/game vs median {median:.3f}/game "
                    f"({row['_ratio']:.3f}x, floor {floor})",
                    locator={"column": flag, "season": row[season_col]},
                    expected=round(median, 4),
                    actual=round(row[flag], 4),
                    metric=round(row["_ratio"], 4),
                    needs_judgment=True,
                    sample=[{"season": row[season_col], "games": row["_denom"], "rate": round(row[flag], 4)}],
                )
            )
    return findings
